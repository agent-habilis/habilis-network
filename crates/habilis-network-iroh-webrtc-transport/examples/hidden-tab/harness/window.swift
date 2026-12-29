// A WebKit window that the harness hides and shows with lines on stdin: `hide`, `show`, `quit`.
//
// window <url> <left> <bottom> <occlusion: default|off|restore> <lifetime in seconds>
//
// It quits on `quit`, when stdin closes, which happens when the harness dies, and at the latest when
// its lifetime ends. macOS is told not to restore its window.
//
// `off` turns WebKit's occlusion detection off, with a private switch of our own view. With a locked
// screen every window counts as covered, so that without the switch no page is ever visible.
// `restore` is off while the window is shown and default while it is hidden: the page gets a visible
// phase with a locked screen, and WebKit treats the hidden window as it would by itself.
import Cocoa
import WebKit

setbuf(stdout, nil)
let arguments = CommandLine.arguments
let url = URL(string: arguments[1])!
let left = Double(arguments[2])!, bottom = Double(arguments[3])!

let app = NSApplication.shared
app.setActivationPolicy(.accessory)
let configuration = WKWebViewConfiguration()
configuration.websiteDataStore = .nonPersistent()
let window = NSWindow(
  contentRect: NSRect(x: left, y: bottom, width: 420, height: 300),
  styleMask: [.titled], backing: .buffered, defer: false)
// A floating window stays on top, so that another window cannot cover it and make the page hidden.
window.level = .floating
window.isRestorable = false
let web = WKWebView(frame: window.contentView!.bounds, configuration: configuration)
func detectOcclusion(_ on: Bool) {
  let selector = NSSelectorFromString("_setWindowOcclusionDetectionEnabled:")
  precondition(web.responds(to: selector), "this WebKit has no occlusion switch")
  typealias Switch = @convention(c) (AnyObject, Selector, Bool) -> Void
  unsafeBitCast(web.method(for: selector), to: Switch.self)(web, selector, on)
}
let occlusion = arguments[4]
if occlusion != "default" { detectOcclusion(false) }
window.contentView!.addSubview(web)
window.orderFrontRegardless()
web.load(URLRequest(url: url))

DispatchQueue.main.asyncAfter(deadline: .now() + Double(arguments[5])!) { exit(0) }

DispatchQueue.global().async {
  while let line = readLine() {
    DispatchQueue.main.async {
      switch line {
      case "hide":
        if occlusion == "restore" { detectOcclusion(true) }
        window.orderOut(nil)
      case "show":
        window.orderFrontRegardless()
        if occlusion == "restore" { detectOcclusion(false) }
      case "dump": web.evaluateJavaScript("void window.handOver()")
      default: exit(0)
      }
      print("done \(line)")
    }
  }
  exit(0)
}
app.run()
