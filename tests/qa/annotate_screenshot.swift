import AppKit
import Foundation

struct Annotation: Codable { let label: String; let x: Double; let y: Double; let w: Double; let h: Double }
struct Input: Codable { let source: String; let destination: String; let annotations: [Annotation] }

let input = try JSONDecoder().decode(Input.self, from: FileHandle.standardInput.readDataToEndOfFile())
guard let image = NSImage(contentsOfFile: input.source) else { fatalError("cannot read source image") }
let sourceSize = image.size
let output = NSImage(size: sourceSize)
output.lockFocus()
image.draw(in: NSRect(origin: .zero, size: sourceSize))
NSColor.systemRed.withAlphaComponent(0.9).setStroke()
let font = NSFont.boldSystemFont(ofSize: max(14, sourceSize.width / 85))
for (index, annotation) in input.annotations.enumerated() {
    let rect = NSRect(x: annotation.x, y: sourceSize.height - annotation.y - annotation.h, width: annotation.w, height: annotation.h)
    let path = NSBezierPath(rect: rect)
    path.lineWidth = 4
    path.stroke()
    let tag = "\(index + 1). \(annotation.label)"
    let attrs: [NSAttributedString.Key: Any] = [
        .font: font,
        .foregroundColor: NSColor.white,
        .backgroundColor: NSColor.systemRed
    ]
    let textSize = (tag as NSString).size(withAttributes: attrs)
    let textRect = NSRect(x: rect.minX, y: min(sourceSize.height - textSize.height, rect.maxY + 3), width: textSize.width + 10, height: textSize.height + 4)
    (tag as NSString).draw(in: textRect, withAttributes: attrs)
}
output.unlockFocus()
guard let tiff = output.tiffRepresentation, let rep = NSBitmapImageRep(data: tiff), let png = rep.representation(using: .png, properties: [:]) else { fatalError("cannot encode png") }
try png.write(to: URL(fileURLWithPath: input.destination))
