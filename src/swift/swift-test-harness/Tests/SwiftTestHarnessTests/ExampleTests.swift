#if canImport(Testing)
import Testing
import RamaHttpCore

@Suite("RamaHttpCore Swift Export Tests")
struct RamaHttpCoreExportTests {
    @Test("RamaHttpCore swift module imported cleanly")
    func testSwiftModuleLoads() throws {
        #expect(Bool(true), "RamaHttpCore swift module imported cleanly")
    }
}
#elseif canImport(XCTest)
import XCTest
import RamaHttpCore

final class RamaHttpCoreExportTests: XCTestCase {
    func testSwiftModuleLoads() throws {
        XCTAssertTrue(true, "RamaHttpCore swift module imported cleanly")
    }
}
#endif
