#if canImport(Testing)
import Testing
import Hyper

@Suite("Hyper Swift Export Tests")
struct HyperExportTests {
    @Test("Hyper swift module imported cleanly")
    func testSwiftModuleLoads() throws {
        #expect(Bool(true), "Hyper swift module imported cleanly")
    }
}
#elseif canImport(XCTest)
import XCTest
import Hyper

final class HyperExportTests: XCTestCase {
    func testSwiftModuleLoads() throws {
        XCTAssertTrue(true, "Hyper swift module imported cleanly")
    }
}
#endif
