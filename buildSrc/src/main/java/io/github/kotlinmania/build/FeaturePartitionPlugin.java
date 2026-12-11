package io.github.kotlinmania.build;

import java.io.File;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.gradle.api.Action;
import org.gradle.api.GradleException;
import org.gradle.api.Named;
import org.gradle.api.NamedDomainObjectCollection;
import org.gradle.api.NamedDomainObjectContainer;
import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.Task;
import org.gradle.api.artifacts.Configuration;
import org.gradle.api.artifacts.ExternalModuleDependencyBundle;
import org.gradle.api.artifacts.VersionCatalog;
import org.gradle.api.artifacts.VersionCatalogsExtension;
import org.gradle.api.attributes.Attribute;
import org.gradle.api.attributes.AttributeContainer;
import org.gradle.api.file.ConfigurableFileCollection;
import org.gradle.api.file.RegularFile;
import org.gradle.api.file.RegularFileProperty;
import org.gradle.api.file.SourceDirectorySet;
import org.gradle.api.provider.Provider;
import org.gradle.api.tasks.TaskCollection;
import org.gradle.api.tasks.TaskProvider;
import org.gradle.api.tasks.bundling.Jar;
import org.gradle.api.tasks.testing.Test;

/**
 * Configures main and test source sets for {@code aarch64}, {@code x86_64}, and {@code wasm32}
 * and declarative feature partitions ({@code project.feature.<name>.*}) across KMP targets,
 * creating both capability-tagged KLIB/JAR compilations and runnable host feature test tasks.
 */
public class FeaturePartitionPlugin implements Plugin<Project> {
    private static final Set<String> APPLE_TARGETS = Set.of(
        "macosArm64",
        "iosArm64",
        "iosSimulatorArm64",
        "tvosArm64",
        "tvosSimulatorArm64",
        "watchosDeviceArm64",
        "watchosSimulatorArm64"
    );

    private static final Set<String> NON_APPLE_NATIVE_TARGETS = Set.of(
        "linuxX64",
        "linuxArm64",
        "mingwX64",
        "androidNativeArm64",
        "androidNativeX64"
    );

    private static final Set<String> APPLE_SIMULATOR_TARGETS = Set.of(
        "iosSimulatorArm64", "tvosSimulatorArm64", "watchosSimulatorArm64"
    );

    private record ArchitectureSourceSet(String name, String parent, List<String> targets) {}

    private static final List<ArchitectureSourceSet> ARCHITECTURE_SOURCE_SETS = List.of(
        new ArchitectureSourceSet("aarch64", "native", List.of(
            "macosArm64",
            "iosArm64",
            "iosSimulatorArm64",
            "tvosArm64",
            "tvosSimulatorArm64",
            "watchosDeviceArm64",
            "watchosSimulatorArm64",
            "linuxArm64",
            "androidNativeArm64"
        )),
        new ArchitectureSourceSet("x86_64", "native", List.of("linuxX64", "mingwX64", "androidNativeX64")),
        new ArchitectureSourceSet("wasm32", "common", List.of("wasmJs", "wasmWasi"))
    );

    private static final List<String> FFI_ACTUAL_EXCLUDE_SOURCE_SETS = List.of(
        "nativeMain",
        "jvmMain",
        "androidMain",
        "jsMain",
        "wasmJsMain",
        "wasmWasiMain"
    );

    private record FeatureSpec(
        String name,
        String capName,
        String baseDirRel,
        String mainRelPath,
        String testRelPath,
        Set<String> eligibleTargets,
        String bundleName,
        String testBundleName,
        List<String> dependsOnFeatures,
        List<String> ffiActualPatterns
    ) {}

    private record FeatureSources(List<String> kotlinDirs, List<String> actualDirs) {
        boolean hasSources() {
            return !kotlinDirs.isEmpty() || !actualDirs.isEmpty();
        }
    }

    private record FeatureTest(Object baseCompilation, FeatureSources sources) {}

    private record FeatureTarget(Named target, Object mainCompilation, FeatureSources main, List<FeatureTest> tests) {}

    private record FeatureTaskDependencies(
        List<Object> compile,
        List<Object> test,
        List<Object> testBinaries
    ) {
        FeatureTaskDependencies() {
            this(new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
        }
    }

    @Override
    public void apply(Project project) {
        List<FeatureSpec> specs = readFeatureSpecs(project);
        registerIdePaths(specs);
        project.afterEvaluate(evaluated -> configureProject(evaluated, specs));
    }

    private static void registerIdePaths(List<FeatureSpec> specs) {
        for (FeatureSpec spec : specs) {
            IdeSourceSetSupport.registerSourceSetDir("feature" + spec.capName() + "Main", spec.mainRelPath());
            IdeSourceSetSupport.registerSourceSetDir("feature" + spec.capName() + "Test", spec.testRelPath());
            for (String targetName : spec.eligibleTargets()) {
                IdeSourceSetSupport.registerSourceSetDir(
                    targetName + "Feature" + spec.capName(),
                    spec.baseDirRel() + "/targets/" + targetName + "Main"
                );
                IdeSourceSetSupport.registerSourceSetDir(
                    targetName + "Feature" + spec.capName() + "Test",
                    spec.baseDirRel() + "/targets/" + targetName + "Test"
                );
            }
            if (spec.eligibleTargets().contains("android")) {
                IdeSourceSetSupport.registerSourceSetDir("androidFeature" + spec.capName() + "Main", spec.mainRelPath());
                IdeSourceSetSupport.registerSourceSetDir("androidFeature" + spec.capName() + "Test", spec.testRelPath());
            }
            if (!spec.ffiActualPatterns().isEmpty()) {
                if (hasAnyNativeTarget(spec.eligibleTargets())) {
                    IdeSourceSetSupport.registerSourceSetDir(
                        "feature" + spec.capName() + "NativeMain",
                        spec.baseDirRel() + "/ffi/nativeMain"
                    );
                }
                if (spec.eligibleTargets().contains("jvm")) {
                    IdeSourceSetSupport.registerSourceSetDir(
                        "feature" + spec.capName() + "JvmMain",
                        spec.baseDirRel() + "/ffi/jvmMain"
                    );
                }
                if (spec.eligibleTargets().contains("js")) {
                    IdeSourceSetSupport.registerSourceSetDir(
                        "feature" + spec.capName() + "JsMain",
                        spec.baseDirRel() + "/ffi/jsMain"
                    );
                }
            }
        }
    }

    private void configureProject(Project project, List<FeatureSpec> specs) {
        Object kotlinExt = project.getExtensions().findByName("kotlin");
        if (kotlinExt == null) {
            return;
        }
        @SuppressWarnings("unchecked")
        NamedDomainObjectContainer<Object> sourceSets =
            (NamedDomainObjectContainer<Object>) invokeNoArg(kotlinExt, "getSourceSets");
        @SuppressWarnings("unchecked")
        NamedDomainObjectCollection<Named> targets =
            (NamedDomainObjectCollection<Named>) invokeNoArg(kotlinExt, "getTargets");

        wireArchitectureSourceSets(project, sourceSets);

        Map<String, FeatureTaskDependencies> featureTasksByTarget = new LinkedHashMap<>();
        for (Named target : targets) {
            featureTasksByTarget.put(target.getName(), new FeatureTaskDependencies());
        }

        if (!specs.isEmpty()) {
            VersionCatalog libs = resolveVersionCatalog(project);
            List<Provider<ExternalModuleDependencyBundle>> commonImplBundles = resolveCommonBundles(
                project,
                libs,
                List.of("project.dependencies.commonMainBundle", "project.dependencies.commonMainApiBundle")
            );
            List<Provider<ExternalModuleDependencyBundle>> commonTestBundles = resolveCommonBundles(
                project,
                libs,
                List.of("project.dependencies.commonTestBundle")
            );
            List<Provider<ExternalModuleDependencyBundle>> testBundles = new ArrayList<>(commonImplBundles);
            testBundles.addAll(commonTestBundles);
            Map<String, Map<String, Object>> compilationsByTargetAndFeature = new LinkedHashMap<>();
            List<FeatureSpec> activeSpecs = new ArrayList<>();

            for (FeatureSpec spec : specs) {
                boolean hasSharedMain = project.file(spec.mainRelPath() + "/kotlin").isDirectory();
                boolean hasSharedTest = project.file(spec.testRelPath() + "/kotlin").isDirectory();
                List<FeatureTarget> featureTargets = selectFeatureTargets(project, targets, spec, hasSharedMain, hasSharedTest);
                if (featureTargets.isEmpty()) {
                    continue;
                }
                activeSpecs.add(spec);
                boolean hasSeparateCompilations = featureTargets.stream().anyMatch(t -> !"android".equals(t.target().getName()));
                Object featureMain = hasSeparateCompilations
                    ? createFeatureMainSourceSet(sourceSets, spec, libs, commonImplBundles, "feature")
                    : null;

                Object featureNativeMain = null;
                Object featureJvmMain = null;
                Object featureJsMain = null;
                if (!spec.ffiActualPatterns().isEmpty()) {
                    if (featureTargets.stream().anyMatch(featureTarget -> isNativeTarget(featureTarget.target()))) {
                        featureNativeMain = createFfiActualSourceSet(
                            sourceSets,
                            "feature" + spec.capName() + "NativeMain",
                            featureMain,
                            spec.baseDirRel() + "/ffi/nativeMain"
                        );
                    }
                    if (featureTargets.stream().anyMatch(featureTarget -> "jvm".equals(featureTarget.target().getName()))) {
                        featureJvmMain = createFfiActualSourceSet(
                            sourceSets,
                            "feature" + spec.capName() + "JvmMain",
                            featureMain,
                            spec.baseDirRel() + "/ffi/jvmMain"
                        );
                    }
                    if (featureTargets.stream().anyMatch(featureTarget -> "js".equals(featureTarget.target().getName()))) {
                        featureJsMain = createFfiActualSourceSet(
                            sourceSets,
                            "feature" + spec.capName() + "JsMain",
                            featureMain,
                            spec.baseDirRel() + "/ffi/jsMain"
                        );
                    }
                }

                boolean hasSeparateTests = featureTargets.stream()
                    .anyMatch(t -> !"android".equals(t.target().getName()) && !t.tests().isEmpty());
                Object featureTest = hasSeparateTests
                    ? createFeatureTestSourceSet(sourceSets, spec, libs, testBundles, "feature")
                    : null;

                for (FeatureTarget featureTarget : featureTargets) {
                    Named target = featureTarget.target();
                    String targetName = target.getName();
                    FeatureTaskDependencies dependencies = featureTasksByTarget.get(targetName);
                    Object mainComp = featureTarget.mainCompilation();
                    if ("android".equals(targetName)) {
                        Object androidFeatureMain = createFeatureMainSourceSet(sourceSets, spec, libs, commonImplBundles, "androidFeature");
                        Object androidFeatureTest = !featureTarget.tests().isEmpty()
                            ? createFeatureTestSourceSet(sourceSets, spec, libs, testBundles, "androidFeature")
                            : null;
                        attachAndroidFeature(sourceSets, spec, featureTarget, androidFeatureMain, androidFeatureTest);
                        dependencies.compile().add(invokeNoArg(mainComp, "getCompileTaskProvider"));
                        for (FeatureTest test : featureTarget.tests()) {
                            dependencies.compile().add(invokeNoArg(test.baseCompilation(), "getCompileTaskProvider"));
                            Object leaf = invokeNoArg(test.baseCompilation(), "getDefaultSourceSet");
                            if ("androidHostTest".equals(((Named) leaf).getName())) {
                                dependencies.test().add(project.getTasks().matching(t -> "testAndroidHostTest".equals(t.getName())));
                            }
                        }
                        continue;
                    }
                    Map<String, Object> targetComps =
                        compilationsByTargetAndFeature.computeIfAbsent(targetName, ignored -> new LinkedHashMap<>());
                    Object featureComp = createFeatureCompilation(target, spec, mainComp, targetComps);
                    targetComps.put(spec.name(), featureComp);

                    Object compDefaultSs = invokeNoArg(featureComp, "getDefaultSourceSet");
                    attachFeatureSourceParents(
                        target,
                        compDefaultSs,
                        featureMain,
                        featureNativeMain,
                        featureJvmMain,
                        featureJsMain
                    );
                    attachFeatureTargetSources(
                        sourceSets, compDefaultSs, featureTarget.main(), spec, "Main"
                    );

                    if (isNativeTarget(target)) {
                        attachFeatureCinterops(project, mainComp, compDefaultSs);
                    }
                    if (isWebTarget(targetName)) {
                        wireWebYarnLockDependency(project, targetName, invokeNoArg(featureComp, "getCompileTaskProvider"));
                        wireWebResourceYarnLockTasks(project, targetName, spec);
                    }

                    exposeCapabilityVariant(project, target, spec, featureComp);
                    dependencies.compile().add(invokeNoArg(featureComp, "getCompileTaskProvider"));

                    for (FeatureTest test : featureTarget.tests()) {
                        Object testComp = createFeatureTestCompilation(target, spec, mainComp, featureComp, targetComps);
                        Object testDefaultSs = invokeNoArg(testComp, "getDefaultSourceSet");
                        invokeOneArg(testDefaultSs, "dependsOn", featureTest);
                        attachFeatureTargetSources(
                            sourceSets, testDefaultSs, test.sources(), spec, "Test"
                        );
                        Object compileTask = invokeNoArg(testComp, "getCompileTaskProvider");
                        dependencies.compile().add(compileTask);
                        if (isNativeTarget(target)) {
                            attachFeatureCinterops(project, mainComp, testDefaultSs);
                        }
                        if (isWebTarget(targetName)) {
                            wireWebYarnLockDependency(project, targetName, compileTask);
                        }
                        registerFeatureTestTasks(project, target, spec, testComp, dependencies);
                    }
                }
            }
            excludeFfiActualsFromMainSourceSets(sourceSets, activeSpecs);
        }

        for (Named target : targets) {
            String targetName = target.getName();
            if (!"metadata".equals(targetName)) {
                registerTargetFeatureTasks(project, target, featureTasksByTarget.get(targetName));
            }
        }

        TaskProvider<Task> compileFeatures = project.getTasks().register("compileFeaturePartitions", task -> {
            task.setGroup("build");
            task.setDescription("Compiles all target-scoped feature main and test partitions.");
            task.dependsOn(featureTasksByTarget.values().stream().flatMap(dependencies -> dependencies.compile().stream()).toList());
        });

        TaskProvider<Task> testFeatures = project.getTasks().register("testFeaturePartitions", task -> {
            task.setGroup("verification");
            task.setDescription("Runs local feature partition tests, including supported Apple simulators.");
            task.dependsOn(featureTasksByTarget.values().stream().flatMap(dependencies -> dependencies.test().stream()).toList());
        });
        Set<String> compileAggregates = Set.of("build", "buildAllTargets", "compileAllTargets");
        project.getTasks().matching(task -> compileAggregates.contains(task.getName()))
            .configureEach(task -> task.dependsOn(compileFeatures));
        Set<String> runtimeAggregates = Set.of("test", "verifyPublicationRuntimes");
        project.getTasks().matching(task -> runtimeAggregates.contains(task.getName()))
            .configureEach(task -> task.dependsOn(testFeatures));
    }

    private static void registerTargetFeatureTasks(Project project, Named target, FeatureTaskDependencies dependencies) {
        String targetName = target.getName();
        String targetCap = targetName.substring(0, 1).toUpperCase(Locale.ROOT) + targetName.substring(1);
        project.getTasks().register("compile" + targetCap + "FeaturePartitions", task -> {
            task.setGroup("build");
            task.setDescription("Compiles feature main and test partitions for " + targetName + ".");
            task.dependsOn(dependencies.compile());
        });
        project.getTasks().register("test" + targetCap + "FeaturePartitions", task -> {
            task.setGroup("verification");
            task.setDescription("Runs feature partition tests for " + targetName + ".");
            task.dependsOn(dependencies.test());
        });
        if (isNativeTarget(target)) {
            project.getTasks().register(targetName + "FeatureTestBinaries", task -> {
                task.setGroup("build");
                task.setDescription("Links feature test binaries for " + targetName + ".");
                task.dependsOn(dependencies.testBinaries());
            });
        }
    }

    private static List<FeatureTarget> selectFeatureTargets(
        Project project,
        NamedDomainObjectCollection<Named> targets,
        FeatureSpec spec,
        boolean hasSharedMain,
        boolean hasSharedTest
    ) {
        List<FeatureTarget> selected = new ArrayList<>();
        for (Named target : targets) {
            if (!spec.eligibleTargets().contains(target.getName())) {
                continue;
            }
            NamedDomainObjectContainer<Object> compilations = compilationContainer(target);
            Object mainCompilation = compilations.getByName("main");
            String platform = isNativeTarget(target) ? "native" : target.getName();
            FeatureSources main = featureSources(
                project, spec, spec.mainRelPath(), targetSourceSets(target, mainCompilation, "Main"), platform + "Main"
            );
            List<FeatureTest> tests = new ArrayList<>();
            // The Android KMP target owns distinct host and device test compilations.
            List<Object> baseTests = "android".equals(target.getName())
                ? compilations.stream().filter(compilation -> compilation != mainCompilation).toList()
                : Optional.ofNullable(compilations.findByName("test")).stream().toList();
            for (Object testCompilation : baseTests) {
                Set<String> testSourceSets = targetSourceSets(target, testCompilation, "Test");
                if ("android".equals(target.getName())) {
                    testSourceSets.add("androidTest");
                }
                FeatureSources test = featureSources(project, spec, spec.testRelPath(), testSourceSets, platform + "Test");
                if (hasSharedTest || test.hasSources()) {
                    tests.add(new FeatureTest(testCompilation, test));
                }
            }
            if (hasSharedMain || main.hasSources() || !tests.isEmpty()) {
                selected.add(new FeatureTarget(target, mainCompilation, main, tests));
            }
        }
        return selected;
    }

    private static FeatureSources featureSources(
        Project project,
        FeatureSpec spec,
        String sharedSourceSetDir,
        Set<String> platformSourceSets,
        String actualSourceSet
    ) {
        List<String> platformKotlinDirs = platformSourceSets.stream()
            .map(name -> spec.baseDirRel() + "/" + name + "/kotlin")
            .filter(path -> !path.equals(sharedSourceSetDir + "/kotlin") && project.file(path).isDirectory())
            .toList();
        Set<String> expectSourceSets = new LinkedHashSet<>(platformSourceSets);
        expectSourceSets.add(project.file(sharedSourceSetDir).getName());
        List<String> actualDirs = expectSourceSets.stream()
            .map(expect -> spec.baseDirRel() + "/ffi/" + expect + "/" + actualSourceSet + "/kotlin")
            .filter(path -> project.file(path).isDirectory())
            .toList();
        return new FeatureSources(platformKotlinDirs, actualDirs);
    }

    private static void attachFeatureTargetSources(
        NamedDomainObjectContainer<Object> sourceSets,
        Object leaf,
        FeatureSources sources,
        FeatureSpec spec,
        String sourceSetSuffix
    ) {
        if (sources.kotlinDirs().isEmpty() || sources.actualDirs().isEmpty()) {
            addKotlinSrcDirs(leaf, sources.kotlinDirs());
        } else {
            // A platform-gated Rust module can itself contain an expect from an extern block.
            // Keep that source set above the leaf where Kotlin compiles the generated actuals.
            String leafName = ((Named) leaf).getName();
            Object platform = sourceSets.maybeCreate(leafName + "Platform" + spec.capName() + sourceSetSuffix);
            Collection<?> parents = (Collection<?>) invokeNoArg(leaf, "getDependsOn");
            for (Object parent : parents) {
                invokeOneArg(platform, "dependsOn", parent);
            }
            invokeOneArg(leaf, "dependsOn", platform);
            addKotlinSrcDirs(platform, sources.kotlinDirs());
        }
        addKotlinSrcDirs(leaf, sources.actualDirs());
    }

    private static void attachAndroidFeature(
        NamedDomainObjectContainer<Object> sourceSets,
        FeatureSpec spec,
        FeatureTarget target,
        Object featureMain,
        Object featureTest
    ) {
        // The Android KMP target owns its compilations. Add enabled features to its normal variants.
        Object main = invokeNoArg(target.mainCompilation(), "getDefaultSourceSet");
        invokeOneArg(featureMain, "dependsOn", sourceSets.getByName("commonMain"));
        invokeOneArg(main, "dependsOn", featureMain);
        attachFeatureTargetSources(sourceSets, main, target.main(), spec, "Main");
        if (featureTest == null) {
            return;
        }
        invokeOneArg(featureTest, "dependsOn", sourceSets.getByName("commonTest"));
        for (FeatureTest test : target.tests()) {
            Object leaf = invokeNoArg(test.baseCompilation(), "getDefaultSourceSet");
            invokeOneArg(leaf, "dependsOn", featureTest);
            attachFeatureTargetSources(sourceSets, leaf, test.sources(), spec, "Test");
        }
    }

    private static Set<String> targetSourceSets(Named target, Object compilation, String suffix) {
        @SuppressWarnings("unchecked")
        Collection<Named> compilationSourceSets = (Collection<Named>) invokeNoArg(compilation, "getAllKotlinSourceSets");
        Set<String> sourceSets = new LinkedHashSet<>();
        for (Named sourceSet : compilationSourceSets) {
            String name = sourceSet.getName();
            if (name.endsWith(suffix) && !("common" + suffix).equals(name)) {
                sourceSets.add(name);
            }
        }
        for (ArchitectureSourceSet architecture : ARCHITECTURE_SOURCE_SETS) {
            if (architecture.targets().contains(target.getName())) {
                sourceSets.add(architecture.name() + suffix);
            }
        }
        return sourceSets;
    }

    private static void wireArchitectureSourceSets(
        Project project,
        NamedDomainObjectContainer<Object> sourceSets
    ) {
        for (String suffix : List.of("Main", "Test")) {
            for (ArchitectureSourceSet architecture : ARCHITECTURE_SOURCE_SETS) {
                wireArchGroup(project, sourceSets, architecture, suffix);
            }
        }
    }

    private static void wireArchGroup(
        Project project,
        NamedDomainObjectContainer<Object> sourceSets,
        ArchitectureSourceSet architecture,
        String suffix
    ) {
        String groupName = architecture.name() + suffix;
        String kotlinDir = "src/targets/" + architecture.name() + "/" + groupName + "/kotlin";
        if (!project.file(kotlinDir).isDirectory()) {
            return;
        }
        List<Object> leaves = architecture.targets().stream()
            .map(target -> sourceSets.findByName(target + suffix))
            .filter(java.util.Objects::nonNull)
            .toList();
        if (leaves.isEmpty()) {
            return;
        }
        Object parentSourceSet = sourceSets.findByName(architecture.parent() + suffix);
        if (parentSourceSet == null) {
            parentSourceSet = sourceSets.getByName("common" + suffix);
        }
        Object groupSs = sourceSets.maybeCreate(groupName);
        invokeOneArg(groupSs, "dependsOn", parentSourceSet);
        setSingleKotlinSrcDir(groupSs, kotlinDir);
        for (Object leaf : leaves) {
            invokeOneArg(leaf, "dependsOn", groupSs);
        }
    }

    private static void excludeFfiActualsFromMainSourceSets(
        NamedDomainObjectContainer<Object> sourceSets,
        List<FeatureSpec> specs
    ) {
        List<String> allPatterns = new ArrayList<>();
        for (FeatureSpec spec : specs) {
            allPatterns.addAll(spec.ffiActualPatterns());
        }
        if (allPatterns.isEmpty()) {
            return;
        }
        for (String ssName : FFI_ACTUAL_EXCLUDE_SOURCE_SETS) {
            Object ss = sourceSets.findByName(ssName);
            if (ss != null) {
                SourceDirectorySet kotlinDirs = (SourceDirectorySet) invokeNoArg(ss, "getKotlin");
                kotlinDirs.exclude(allPatterns);
            }
        }
    }

    private static Object createFeatureMainSourceSet(
        NamedDomainObjectContainer<Object> sourceSets,
        FeatureSpec spec,
        VersionCatalog libs,
        List<Provider<ExternalModuleDependencyBundle>> commonBundles,
        String sourceSetPrefix
    ) {
        Object ss = sourceSets.maybeCreate(sourceSetPrefix + spec.capName() + "Main");
        setSingleKotlinSrcDir(ss, spec.mainRelPath() + "/kotlin");
        configureFeatureDependencies(ss, spec, libs, commonBundles, false);
        return ss;
    }

    private static Object createFeatureTestSourceSet(
        NamedDomainObjectContainer<Object> sourceSets,
        FeatureSpec spec,
        VersionCatalog libs,
        List<Provider<ExternalModuleDependencyBundle>> commonBundles,
        String sourceSetPrefix
    ) {
        Object ss = sourceSets.maybeCreate(sourceSetPrefix + spec.capName() + "Test");
        setSingleKotlinSrcDir(ss, spec.testRelPath() + "/kotlin");
        configureFeatureDependencies(ss, spec, libs, commonBundles, true);
        return ss;
    }

    private static Object createFfiActualSourceSet(
        NamedDomainObjectContainer<Object> sourceSets,
        String ssName,
        Object parentSs,
        String isolatedRelDir
    ) {
        Object ss = sourceSets.maybeCreate(ssName);
        invokeOneArg(ss, "dependsOn", parentSs);
        setSingleKotlinSrcDir(ss, isolatedRelDir + "/kotlin");
        return ss;
    }

    private static void attachFeatureSourceParents(
        Named target,
        Object compDefaultSs,
        Object featureMain,
        Object featureNativeMain,
        Object featureJvmMain,
        Object featureJsMain
    ) {
        String targetName = target.getName();
        if (featureNativeMain != null && isNativeTarget(target)) {
            invokeOneArg(compDefaultSs, "dependsOn", featureNativeMain);
        } else if (featureJvmMain != null && "jvm".equals(targetName)) {
            invokeOneArg(compDefaultSs, "dependsOn", featureJvmMain);
        } else if (featureJsMain != null && "js".equals(targetName)) {
            invokeOneArg(compDefaultSs, "dependsOn", featureJsMain);
        } else {
            invokeOneArg(compDefaultSs, "dependsOn", featureMain);
        }
    }

    private static void attachFeatureCinterops(
        Project project,
        Object mainComp,
        Object targetSourceSet
    ) {
        @SuppressWarnings("unchecked")
        NamedDomainObjectContainer<Object> cinterops =
            (NamedDomainObjectContainer<Object>) invokeNoArg(mainComp, "getCinterops");
        cinterops.all(cinterop -> {
            String taskName = (String) invokeNoArg(cinterop, "getInteropProcessingTaskName");
            TaskProvider<?> cinteropTask = project.getTasks().named(taskName);
            ConfigurableFileCollection klibFiles = project.files(cinteropTask.map(t -> t.getOutputs().getFiles()));
            klibFiles.builtBy(cinteropTask);
            invokeActionMethod(targetSourceSet, "dependencies", handler -> invokeOneArg(handler, "implementation", klibFiles));
        });
    }

    private static Object createFeatureCompilation(
        Named target,
        FeatureSpec spec,
        Object mainComp,
        Map<String, Object> existingTargetComps
    ) {
        NamedDomainObjectContainer<Object> compilations = compilationContainer(target);
        Object featureComp = compilations.create("feature" + spec.capName());
        invokeOneArg(featureComp, "associateWith", mainComp);
        for (String depFeature : spec.dependsOnFeatures()) {
            Object depComp = existingTargetComps.get(depFeature);
            if (depComp != null) {
                invokeOneArg(featureComp, "associateWith", depComp);
            }
        }
        return featureComp;
    }

    private static Object createFeatureTestCompilation(
        Named target,
        FeatureSpec spec,
        Object mainComp,
        Object featureComp,
        Map<String, Object> existingTargetComps
    ) {
        NamedDomainObjectContainer<Object> compilations = compilationContainer(target);
        Object testComp = compilations.create("feature" + spec.capName() + "Test");
        invokeOneArg(testComp, "associateWith", mainComp);
        invokeOneArg(testComp, "associateWith", featureComp);
        for (String depFeature : spec.dependsOnFeatures()) {
            Object depComp = existingTargetComps.get(depFeature);
            if (depComp != null) {
                invokeOneArg(testComp, "associateWith", depComp);
            }
        }
        return testComp;
    }

    private static void exposeCapabilityVariant(
        Project project,
        Named target,
        FeatureSpec spec,
        Object featureComp
    ) {
        String targetName = target.getName();
        String apiElementsName = (String) invokeNoArg(target, "getApiElementsConfigurationName");
        Configuration srcApiElements = project.getConfigurations().findByName(apiElementsName);
        String publishName = prop(project, "project.name", project.getName());
        String configName = targetName + "Feature" + spec.capName() + "ApiElements";

        Object outgoingArtifact;
        if (isNativeTarget(target)) {
            outgoingArtifact = invokeNoArg(featureComp, "getCompileTaskProvider");
        } else {
            boolean jvm = "jvm".equals(targetName);
            Object output = invokeNoArg(featureComp, "getOutput");
            Object archiveContents = invokeNoArg(output, jvm ? "getClassesDirs" : "getAllOutputs");
            outgoingArtifact = project.getTasks().register(
                targetName + "Feature" + spec.capName() + (jvm ? "Jar" : "Klib"),
                Jar.class,
                jar -> {
                    jar.setGroup("build");
                    jar.getDestinationDirectory().set(project.getLayout().getBuildDirectory().dir("libs"));
                    jar.getArchiveClassifier().set(targetName + "-feature-" + spec.name());
                    if (!jvm) {
                        jar.getArchiveExtension().set("klib");
                    }
                    jar.from(archiveContents);
                }
            );
        }

        project.getConfigurations().create(configName, cfg -> {
            cfg.setCanBeConsumed(true);
            cfg.setCanBeResolved(false);
            cfg.getOutgoing().capability(project.getGroup() + ":" + publishName + "-" + spec.name() + ":" + project.getVersion());
            if (srcApiElements != null) {
                copyTargetAttributes(srcApiElements.getAttributes(), cfg.getAttributes());
            }
            cfg.getOutgoing().artifact(outgoingArtifact);
        });
    }

    @SuppressWarnings("unchecked")
    private static void copyTargetAttributes(AttributeContainer src, AttributeContainer dst) {
        for (Attribute<?> attr : src.keySet()) {
            Object val = src.getAttribute(attr);
            if (val != null) {
                dst.attribute((Attribute<Object>) attr, val);
            }
        }
    }

    private static void registerFeatureTestTasks(
        Project project,
        Named target,
        FeatureSpec spec,
        Object testComp,
        FeatureTaskDependencies dependencies
    ) {
        String targetName = target.getName();
        String runName = "feature" + spec.capName();
        boolean web = isWebTarget(targetName);
        if ("jvm".equals(targetName) || web) {
            @SuppressWarnings("unchecked")
            NamedDomainObjectContainer<Object> testRuns =
                (NamedDomainObjectContainer<Object>) invokeNoArg(target, "getTestRuns");
            Object testRun = testRuns.create(runName, run -> invokeOneArg(run, "setExecutionSourceFrom", testComp));
            Object aggTask = invokeNoArg(testRun, "getExecutionTask");
            if (web) {
                wireWebYarnLockDependency(project, targetName, aggTask);
                Object binaries = invokeNoArg(target, "getBinaries");
                List<?> executables = (List<?>) invokeOneArg(binaries, "executable", testComp);
                Object development = executables.stream()
                    .filter(binary -> "DEVELOPMENT".equals(((Enum<?>) invokeNoArg(binary, "getMode")).name()))
                    .findFirst()
                    .orElseThrow(() -> new GradleException("Missing feature test executable for " + targetName + " " + spec.name()));
                @SuppressWarnings("unchecked")
                Provider<RegularFile> input = (Provider<RegularFile>) invokeNoArg(
                    development, "wasmWasi".equals(targetName) ? "getMainFile" : "getMainFileSyncPath"
                );
                invokeActionMethod(testRun, "configureAllExecutions", execRun -> {
                    TaskProvider<?> task = (TaskProvider<?>) invokeNoArg(execRun, "getExecutionTask");
                    wireWebYarnLockDependency(project, targetName, task);
                    wireWebFeatureTestToBaseRuntime(project, spec, task);
                    // The Kotlin plugin otherwise supplies the default test executable to every run.
                    task.configure(exec -> ((RegularFileProperty) invokeNoArg(exec, "getInputFileProperty")).set(input));
                });
            } else {
                ((TaskProvider<?>) aggTask).configure(task -> {
                    ((Test) task).getFilter().setFailOnNoMatchingTests(false);
                    if (project.getTasks().getNames().contains("buildAllTargets")) {
                        task.mustRunAfter("buildAllTargets");
                    }
                });
            }
            dependencies.test().add(aggTask);
            return;
        }
        if (isNativeTarget(target)) {
            boolean hasKotlinTestRun = isNativeTargetWithTests(target);
            String targetCap = targetName.substring(0, 1).toUpperCase(Locale.ROOT) + targetName.substring(1);
            String validationTask = "validate" + targetCap + "Runtime";
            boolean hasNativeRunner = NON_APPLE_NATIVE_TARGETS.contains(targetName)
                && project.getTasks().getNames().contains(validationTask);
            if (!hasKotlinTestRun && !hasNativeRunner) {
                return;
            }
            Object binaries = invokeNoArg(target, "getBinaries");
            Object debugType = invokeNoArg(binaries, "getDEBUG");
            Action<Object> configureBinary = testExec -> invokeOneArg(testExec, "setCompilation", testComp);
            invokeTestBinaryCreation(binaries, runName, Collections.singletonList(debugType), configureBinary);
            Object testBinary = findNativeTestBinary(binaries, runName, debugType);
            Object linkTask = invokeNoArg(testBinary, "getLinkTaskProvider");
            dependencies.testBinaries().add(linkTask);
            if (hasKotlinTestRun) {
                @SuppressWarnings("unchecked")
                NamedDomainObjectContainer<Object> testRuns =
                    (NamedDomainObjectContainer<Object>) invokeNoArg(target, "getTestRuns");
                Object testRun = testRuns.create(runName, run -> invokeOneArg(run, "setExecutionSourceFrom", testBinary));
                if (isLocallyRunnableNativeTarget(targetName)) {
                    dependencies.test().add(invokeNoArg(testRun, "getExecutionTask"));
                    return;
                }
            }
            if (hasNativeRunner) {
                dependencies.test().add(registerNativeFeatureValidation(project, targetCap, spec, validationTask, testBinary, linkTask));
            }
        }
    }

    private static void wireWebFeatureTestToBaseRuntime(Project project, FeatureSpec spec, TaskProvider<?> featureTask) {
        String featureSuffix = "Feature" + spec.capName() + "Test";
        String featureTaskName = featureTask.getName();
        if (featureTaskName.endsWith(featureSuffix)) {
            String baseTaskName = featureTaskName.substring(0, featureTaskName.length() - featureSuffix.length()) + "Test";
            project.getTasks().matching(task -> baseTaskName.equals(task.getName()))
                .configureEach(task -> task.dependsOn(featureTask));
        }
    }

    private static TaskProvider<BuildToolTask> registerNativeFeatureValidation(
        Project project,
        String targetCap,
        FeatureSpec spec,
        String validationTask,
        Object testBinary,
        Object linkTask
    ) {
        TaskProvider<BuildToolTask> base = project.getTasks().named(validationTask, BuildToolTask.class);
        String name = "validate" + targetCap + "Feature" + spec.capName() + "Runtime";
        return project.getTasks().register(name, BuildToolTask.class, task -> {
            task.setGroup("verification");
            task.setDescription("Runs the linked " + spec.name() + " feature tests on " + targetCap + ".");
            task.dependsOn(linkTask);
            task.mustRunAfter(base);
            task.getToolClass().set(base.flatMap(BuildToolTask::getToolClass));
            task.getArguments().set(base.flatMap(BuildToolTask::getArguments).map(arguments -> {
                List<String> adapted = new ArrayList<>(arguments);
                int binary = adapted.indexOf("--binary");
                int report = adapted.indexOf("--report-dir");
                if (binary < 0 || binary + 1 >= adapted.size() || report < 0 || report + 1 >= adapted.size()) {
                    throw new GradleException(validationTask + " must configure --binary and --report-dir");
                }
                adapted.set(binary + 1, ((File) invokeNoArg(testBinary, "getOutputFile")).getAbsolutePath());
                adapted.set(report + 1, new File(adapted.get(report + 1), "features/" + spec.name()).getPath());
                return adapted;
            }));
        });
    }

    private static boolean isWebTarget(String name) {
        return "js".equals(name) || "wasmJs".equals(name) || "wasmWasi".equals(name);
    }

    private static String yarnUpgradeTaskName(String targetName) {
        return "js".equals(targetName) ? "kotlinUpgradeYarnLock" : "kotlinWasmUpgradeYarnLock";
    }

    private static void wireWebYarnLockDependency(Project project, String targetName, Object taskProviderObj) {
        TaskCollection<Task> yarnLock = project.getRootProject().getTasks().matching(
            t -> yarnUpgradeTaskName(targetName).equals(t.getName())
        );
        if (taskProviderObj instanceof TaskProvider<?> provider) {
            provider.configure(task -> task.dependsOn(yarnLock));
        }
    }

    private static void wireWebResourceYarnLockTasks(Project project, String targetName, FeatureSpec spec) {
        String runCap = "Feature" + spec.capName();
        String mainResTask = targetName + runCap + "ProcessResources";
        String testResTask = targetName + runCap + "TestProcessResources";
        TaskCollection<Task> yarnLock = project.getRootProject().getTasks().matching(
            t -> yarnUpgradeTaskName(targetName).equals(t.getName())
        );
        project.getTasks().matching(t -> mainResTask.equals(t.getName()) || testResTask.equals(t.getName()))
            .configureEach(task -> task.dependsOn(yarnLock));
    }

    private static void invokeTestBinaryCreation(
        Object binaries,
        String prefix,
        Collection<?> buildTypes,
        Action<?> action
    ) {
        for (Method m : binaries.getClass().getMethods()) {
            if ("test".equals(m.getName()) && m.getParameterCount() == 3) {
                Class<?>[] params = m.getParameterTypes();
                if (params[0] == String.class
                    && Collection.class.isAssignableFrom(params[1])
                    && Action.class.isAssignableFrom(params[2])) {
                    try {
                        m.invoke(binaries, prefix, buildTypes, action);
                        return;
                    } catch (ReflectiveOperationException e) {
                        throw new GradleException("Failed creating native test binary '" + prefix + "'", e);
                    }
                }
            }
        }
        throw new GradleException("KotlinNativeBinaryContainer.test(String, Collection, Action) not found");
    }

    private static Object findNativeTestBinary(Object binaries, String prefix, Object buildType) {
        for (Method m : binaries.getClass().getMethods()) {
            if ("getTest".equals(m.getName()) && m.getParameterCount() == 2) {
                Class<?>[] params = m.getParameterTypes();
                if (params[0] == String.class && params[1].isInstance(buildType)) {
                    try {
                        return m.invoke(binaries, prefix, buildType);
                    } catch (ReflectiveOperationException e) {
                        throw new GradleException("Failed retrieving native test binary '" + prefix + "'", e);
                    }
                }
            }
        }
        throw new GradleException("KotlinNativeBinaryContainer.getTest(String, NativeBuildType) not found");
    }

    private static boolean isLocallyRunnableNativeTarget(String targetName) {
        String osName = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        String arch = System.getProperty("os.arch", "").toLowerCase(Locale.ROOT);
        boolean isArm64 = arch.contains("aarch64") || arch.contains("arm64");
        if (osName.contains("mac")) {
            return isArm64 && ("macosArm64".equals(targetName) || APPLE_SIMULATOR_TARGETS.contains(targetName));
        }
        if (osName.contains("linux")) {
            return (isArm64 && "linuxArm64".equals(targetName)) || (!isArm64 && "linuxX64".equals(targetName));
        }
        if (osName.contains("win")) {
            return "mingwX64".equals(targetName);
        }
        return false;
    }

    private static void configureFeatureDependencies(
        Object sourceSet,
        FeatureSpec spec,
        VersionCatalog libs,
        List<Provider<ExternalModuleDependencyBundle>> commonBundles,
        boolean isTest
    ) {
        Action<Object> depAction = handler -> {
            if (isTest) {
                Object kotlinTestDep = invokeOneArg(handler, "kotlin", "test");
                invokeOneArg(handler, "implementation", kotlinTestDep);
            }
            for (Provider<ExternalModuleDependencyBundle> commonBundle : commonBundles) {
                invokeOneArg(handler, "implementation", commonBundle);
            }
            if (libs == null) {
                return;
            }
            Set<String> bundleNames = new LinkedHashSet<>();
            bundleNames.add(spec.bundleName());
            if (isTest) {
                bundleNames.add(spec.testBundleName());
            }
            for (String bundleName : bundleNames) {
                if (!bundleName.isEmpty()) {
                    Provider<ExternalModuleDependencyBundle> bundle = libs.findBundle(bundleName).orElseThrow(
                        () -> new GradleException("Missing libs bundle '" + bundleName + "' in libs.versions.toml")
                    );
                    invokeOneArg(handler, "implementation", bundle);
                }
            }
        };
        invokeActionMethod(sourceSet, "dependencies", depAction);
    }

    private static VersionCatalog resolveVersionCatalog(Project project) {
        VersionCatalogsExtension catalogs = project.getExtensions().findByType(VersionCatalogsExtension.class);
        return catalogs != null ? catalogs.find("libs").orElse(null) : null;
    }

    private static List<Provider<ExternalModuleDependencyBundle>> resolveCommonBundles(
        Project project,
        VersionCatalog libs,
        List<String> propKeys
    ) {
        List<Provider<ExternalModuleDependencyBundle>> result = new ArrayList<>();
        if (libs == null) {
            return result;
        }
        for (String propKey : propKeys) {
            String bundleName = prop(project, propKey, "");
            if (!bundleName.isEmpty()) {
                libs.findBundle(bundleName).ifPresent(result::add);
            }
        }
        return result;
    }

    private static List<FeatureSpec> readFeatureSpecs(Project project) {
        Set<String> names = new LinkedHashSet<>();
        for (String name : splitCsv(prop(project, "project.features", ""))) {
            if (!"benchmark".equals(name)) {
                names.add(name);
            }
        }
        for (String key : project.getProviders().gradlePropertiesPrefixedBy("project.feature.").getOrElse(Collections.emptyMap()).keySet()) {
            String rest = key.substring("project.feature.".length());
            int dot = rest.indexOf('.');
            if (dot > 0) {
                names.add(rest.substring(0, dot));
            }
        }

        List<FeatureSpec> specs = new ArrayList<>();
        for (String rawName : names) {
            String name = rawName.trim();
            if (name.isEmpty()) {
                continue;
            }
            String camel = slugToCamelCase(name);
            String cap = camel.substring(0, 1).toUpperCase(Locale.ROOT) + camel.substring(1);
            String prefix = "project.feature." + name + ".";
            String baseDir = trimSlashes(prop(project, prefix + "dir", "src/features/" + name));
            String mainRel = trimSlashes(prop(project, prefix + "mainDir", baseDir + "/" + camel + "Main"));
            String testRel = trimSlashes(prop(project, prefix + "testDir", baseDir + "/" + camel + "Test"));
            Set<String> eligibleTargets = expandTargets(splitCsv(prop(project, prefix + "targets", "")));
            String bundleName = prop(project, prefix + "bundle", "");
            String testBundleName = prop(project, prefix + "testBundle", "");
            List<String> deps = splitCsv(prop(project, prefix + "dependsOn", ""));
            List<String> ffiActuals = splitCsv(prop(project, prefix + "ffiActuals", ""));
            specs.add(new FeatureSpec(
                name, cap, baseDir, mainRel, testRel, eligibleTargets, bundleName, testBundleName, deps, ffiActuals
            ));
        }
        return specs;
    }

    private static Set<String> expandTargets(List<String> raw) {
        Set<String> out = new LinkedHashSet<>();
        for (String token : raw) {
            if ("apple".equals(token)) {
                out.addAll(APPLE_TARGETS);
            } else if ("native".equals(token)) {
                out.addAll(APPLE_TARGETS);
                out.addAll(NON_APPLE_NATIVE_TARGETS);
            } else {
                out.add(token);
            }
        }
        return out;
    }

    private static List<String> splitCsv(String raw) {
        if (raw == null || raw.isBlank()) {
            return Collections.emptyList();
        }
        List<String> result = new ArrayList<>();
        for (String part : raw.split(",")) {
            String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                result.add(trimmed);
            }
        }
        return result;
    }

    private static String slugToCamelCase(String slug) {
        String[] parts = slug.toLowerCase(Locale.ROOT).replace('_', '-').split("-");
        StringBuilder sb = new StringBuilder();
        for (String part : parts) {
            if (part.isEmpty()) {
                continue;
            }
            if (sb.length() == 0) {
                sb.append(part);
            } else {
                sb.append(part.substring(0, 1).toUpperCase(Locale.ROOT)).append(part.substring(1));
            }
        }
        return sb.isEmpty() ? slug : sb.toString();
    }

    private static String trimSlashes(String path) {
        String p = path.replace('\\', '/');
        while (p.startsWith("/")) {
            p = p.substring(1);
        }
        while (p.endsWith("/")) {
            p = p.substring(0, p.length() - 1);
        }
        return p;
    }

    private static String prop(Project project, String key, String defaultValue) {
        return project.getProviders().gradleProperty(key).map(String::trim).getOrElse(defaultValue);
    }

    private static boolean hasAnyNativeTarget(Set<String> eligible) {
        for (String targetName : eligible) {
            if (APPLE_TARGETS.contains(targetName) || NON_APPLE_NATIVE_TARGETS.contains(targetName)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isNativeTarget(Object target) {
        return hasClassInHierarchy(target.getClass(), "org.jetbrains.kotlin.gradle.plugin.mpp.KotlinNativeTarget");
    }

    private static boolean isNativeTargetWithTests(Object target) {
        return hasClassInHierarchy(target.getClass(), "org.jetbrains.kotlin.gradle.plugin.mpp.KotlinNativeTargetWithTests");
    }

    private static boolean hasClassInHierarchy(Class<?> cls, String fqn) {
        for (Class<?> cur = cls; cur != null; cur = cur.getSuperclass()) {
            if (fqn.equals(cur.getName())) {
                return true;
            }
            for (Class<?> iface : cur.getInterfaces()) {
                if (fqn.equals(iface.getName())) {
                    return true;
                }
            }
        }
        return false;
    }

    private static void setSingleKotlinSrcDir(Object sourceSet, String relDir) {
        SourceDirectorySet kotlinDirs = (SourceDirectorySet) invokeNoArg(sourceSet, "getKotlin");
        kotlinDirs.setSrcDirs(Collections.singletonList(relDir));
    }

    private static void addKotlinSrcDirs(Object sourceSet, List<String> relDirs) {
        SourceDirectorySet kotlinDirs = (SourceDirectorySet) invokeNoArg(sourceSet, "getKotlin");
        for (String dir : relDirs) {
            kotlinDirs.srcDir(dir);
        }
    }

    @SuppressWarnings("unchecked")
    private static NamedDomainObjectContainer<Object> compilationContainer(Object target) {
        return (NamedDomainObjectContainer<Object>) invokeNoArg(target, "getCompilations");
    }

    private static Object invokeNoArg(Object target, String methodName) {
        try {
            return target.getClass().getMethod(methodName).invoke(target);
        } catch (ReflectiveOperationException e) {
            throw new GradleException("Failed invoking " + target.getClass().getName() + "#" + methodName + "()", e);
        }
    }

    private static Object invokeOneArg(Object target, String methodName, Object arg) {
        for (Method m : target.getClass().getMethods()) {
            if (methodName.equals(m.getName()) && m.getParameterCount() == 1 && m.getParameterTypes()[0].isInstance(arg)) {
                try {
                    return m.invoke(target, arg);
                } catch (ReflectiveOperationException e) {
                    throw new GradleException("Failed invoking " + target.getClass().getName() + "#" + methodName, e);
                }
            }
        }
        throw new GradleException("Method " + methodName + "(" + arg.getClass().getName() + ") not found on " + target.getClass().getName());
    }

    private static void invokeActionMethod(Object target, String methodName, Action<?> action) {
        for (Method m : target.getClass().getMethods()) {
            if (methodName.equals(m.getName()) && m.getParameterCount() == 1 && Action.class.isAssignableFrom(m.getParameterTypes()[0])) {
                try {
                    m.invoke(target, action);
                    return;
                } catch (ReflectiveOperationException e) {
                    throw new GradleException("Failed invoking " + target.getClass().getName() + "#" + methodName + "(Action)", e);
                }
            }
        }
        throw new GradleException("Method " + methodName + "(Action) not found on " + target.getClass().getName());
    }
}
