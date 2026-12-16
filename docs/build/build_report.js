// Build docs/final_report.docx from docs/final_report.md (run from the repo root).
//   NODE_PATH=<dir with node_modules/docx> node docs/build/build_report.js
// Supports the subset of Markdown the report uses: a front-matter block (title page), # / ## headings,
// paragraphs, "- " bullets (two levels), "1. " lists, pipe tables, ![caption](path){width=inches} images,
// ``` code blocks, and inline **bold**, *italic*, `code` and [text](url) links.
const fs = require("fs");
const path = require("path");
const {
  Document, Packer, Paragraph, TextRun, HeadingLevel, AlignmentType, Table, TableRow, TableCell, WidthType,
  BorderStyle, ShadingType, ImageRun, TableOfContents, PageBreak, Footer, PageNumber, LevelFormat, ExternalHyperlink,
} = require("docx");

const ROOT = process.cwd();
const SRC = path.join(ROOT, "docs/final_report.md");
const OUT = path.join(ROOT, "docs/final_report.docx");
const FONT = "Calibri";
const BODY = 22;            // half-points: 11 pt
const SMALL = 18;           // 9 pt (tables, captions, code)
const ACCENT = "1F3A5F";    // headings, table header
const TEXT_W = 9360;        // DXA: US Letter 8.5" - 2 x 1" margins

// ---------------------------------------------------------------- inline formatting
function runs(text, base = {}) {
  const out = [];
  const re = /(\*\*[^*]+\*\*|\*[^*]+\*|`[^`]+`|\[[^\]]+\]\([^)]+\)|https?:\/\/[^\s)]+)/g;
  let last = 0, m;
  const plain = (t) => t && out.push(new TextRun({ text: t, font: FONT, size: base.size || BODY, ...base }));
  while ((m = re.exec(text))) {
    plain(text.slice(last, m.index));
    const tok = m[0];
    if (tok.startsWith("**")) out.push(new TextRun({ text: tok.slice(2, -2), bold: true, font: FONT, size: base.size || BODY, ...base }));
    else if (tok.startsWith("`")) out.push(new TextRun({ text: tok.slice(1, -1), font: "Courier New", size: (base.size || BODY) - 2, ...base }));
    else if (tok.startsWith("*")) out.push(new TextRun({ text: tok.slice(1, -1), italics: true, font: FONT, size: base.size || BODY, ...base }));
    else {
      const [label, url] = tok.startsWith("[") ? [tok.slice(1, tok.indexOf("]")), tok.slice(tok.indexOf("(") + 1, -1)] : [tok, tok];
      out.push(new ExternalHyperlink({ link: url, children: [new TextRun({ text: label, style: "Hyperlink", font: FONT, size: base.size || BODY })] }));
    }
    last = m.index + tok.length;
  }
  plain(text.slice(last));
  return out;
}

// ---------------------------------------------------------------- block parsing
function parse(md) {
  const lines = md.replace(/\r/g, "").split("\n");
  let i = 0;
  const meta = {};
  if (lines[0] === "---") {
    for (i = 1; lines[i] !== "---"; i++) {
      const k = lines[i].indexOf(":");
      meta[lines[i].slice(0, k).trim()] = lines[i].slice(k + 1).trim();
    }
    i++;
  }
  const blocks = [];
  let para = [];
  const flush = () => { if (para.length) { blocks.push({ t: "p", text: para.join(" ") }); para = []; } };
  for (; i < lines.length; i++) {
    const l = lines[i];
    if (!l.trim()) { flush(); continue; }
    let m;
    if ((m = l.match(/^(#{1,3}) (.*)$/))) { flush(); blocks.push({ t: "h", level: m[1].length, text: m[2] }); continue; }
    if ((m = l.match(/^!\[([^\]]*)\]\(([^)]+)\)(\{width=([\d.]+)\})?/))) {
      flush(); blocks.push({ t: "img", caption: m[1], src: m[2], width: parseFloat(m[4] || "6") }); continue;
    }
    if (l.startsWith("```")) {
      flush(); const code = [];
      for (i++; !lines[i].startsWith("```"); i++) code.push(lines[i]);
      blocks.push({ t: "code", lines: code }); continue;
    }
    if (l.startsWith("|")) {
      flush(); const rows = [];
      for (; i < lines.length && lines[i].startsWith("|"); i++) rows.push(lines[i]);
      i--;
      const cells = (r) => r.replace(/^\|/, "").replace(/\|$/, "").split("|").map((c) => c.trim());
      const align = cells(rows[1]).map((c) => (c.endsWith(":") ? "right" : "left"));
      blocks.push({ t: "table", head: cells(rows[0]), align, body: rows.slice(2).map(cells) }); continue;
    }
    if ((m = l.match(/^(\s*)- (.*)$/))) { flush(); blocks.push({ t: "li", level: m[1].length >= 2 ? 1 : 0, text: m[2] }); continue; }
    if ((m = l.match(/^(\s*)\d+\. (.*)$/))) { flush(); blocks.push({ t: "ol", text: m[2] }); continue; }
    if (para.length === 0 && blocks.length && ["li", "ol"].includes(blocks[blocks.length - 1].t) && /^\s{2,}/.test(l)) {
      blocks[blocks.length - 1].text += " " + l.trim(); continue;   // continuation of a list item
    }
    para.push(l.trim());
  }
  flush();
  return { meta, blocks };
}

// ---------------------------------------------------------------- block rendering
function pngSize(file) {
  const b = fs.readFileSync(file);
  return { w: b.readUInt32BE(16), h: b.readUInt32BE(20), data: b };
}

function table(b) {
  const n = b.head.length;
  // column widths: proportional to the longest text in each column, at least 10% of the width
  // and never narrower than the column's longest single word (so words don't break mid-word)
  const strip = (t) => t.replace(/\*\*|`|\*/g, "");
  const len = b.head.map((h, c) => Math.max(h.length, ...b.body.map((r) => strip(r[c] || "").length)));
  const wordW = (t) => Math.max(...t.split(/\s+/).map((w) => (w.includes("`") ? 125 : 105) * strip(w).length));
  const word = b.head.map((h, c) => Math.max(...[h, ...b.body.map((r) => r[c] || "")].map(wordW)));
  const raw = len.map((x) => Math.max(x, 8));
  const tot = raw.reduce((a, x) => a + x, 0);
  let widths = raw.map((x, c) => Math.max(Math.round((TEXT_W * x) / tot), Math.round(TEXT_W * 0.1), word[c] + 220));
  const over = widths.reduce((a, x) => a + x, 0) - TEXT_W;   // take any excess from the widest column
  if (over > 0) widths[widths.indexOf(Math.max(...widths))] -= over;
  const fix = TEXT_W - widths.reduce((a, x) => a + x, 0);
  widths[widths.indexOf(Math.max(...widths))] += fix;
  const border = { style: BorderStyle.SINGLE, size: 4, color: "BFC7D1" };
  const borders = { top: border, bottom: border, left: border, right: border };
  const cell = (text, c, header) => new TableCell({
    width: { size: widths[c], type: WidthType.DXA }, borders,
    shading: header ? { type: ShadingType.CLEAR, color: "auto", fill: ACCENT } : undefined,
    margins: { top: 60, bottom: 60, left: 100, right: 100 },
    children: [new Paragraph({
      alignment: !header && b.align[c] === "right" ? AlignmentType.RIGHT : AlignmentType.LEFT,
      children: runs(text, header ? { size: SMALL, bold: true, color: "FFFFFF" } : { size: SMALL }),
    })],
  });
  return new Table({
    width: { size: TEXT_W, type: WidthType.DXA }, columnWidths: widths,
    rows: [new TableRow({ tableHeader: true, cantSplit: true, children: b.head.map((h, c) => cell(h, c, true)) }),
      ...b.body.map((r) => new TableRow({ cantSplit: true, children: Array.from({ length: n }, (_, c) => cell(r[c] || "", c, false)) }))],
  });
}

function render(blocks) {
  const out = [];
  let olInstance = 0, prevOl = false, figure = 0;
  for (const [k, b] of blocks.entries()) {
    if (b.t !== "ol") prevOl = false;
    if (b.t === "h") {
      const level = [HeadingLevel.HEADING_1, HeadingLevel.HEADING_2, HeadingLevel.HEADING_3][b.level - 1];
      if (b.level === 1 && out.length) out.push(new Paragraph({ children: [new PageBreak()] }));
      out.push(new Paragraph({ heading: level, children: [new TextRun({ text: b.text })] }));
    } else if (b.t === "p") {
      const keepNext = blocks[k + 1] && blocks[k + 1].t === "table";   // a label paragraph stays with its table
      out.push(new Paragraph({ spacing: { after: 120, line: 276 }, keepNext, children: runs(b.text) }));
    } else if (b.t === "li") {
      out.push(new Paragraph({ numbering: { reference: "bullets", level: b.level }, spacing: { after: 60, line: 264 }, children: runs(b.text) }));
    } else if (b.t === "ol") {
      if (!prevOl) olInstance++;
      prevOl = true;
      out.push(new Paragraph({ numbering: { reference: "numbers", level: 0, instance: olInstance }, spacing: { after: 60, line: 264 }, children: runs(b.text) }));
    } else if (b.t === "table") {
      out.push(table(b));
      if (k < blocks.length - 1) out.push(new Paragraph({ spacing: { after: 120 }, children: [] }));
    } else if (b.t === "code") {
      for (const l of b.lines) {
        out.push(new Paragraph({ shading: { type: ShadingType.CLEAR, color: "auto", fill: "F2F4F7" }, spacing: { after: 0 },
          children: [new TextRun({ text: l || " ", font: "Courier New", size: SMALL })] }));
      }
      out.push(new Paragraph({ spacing: { after: 120 }, children: [] }));
    } else if (b.t === "img") {
      figure++;
      const { w, h, data } = pngSize(path.join(ROOT, "docs", b.src));
      const wPx = Math.round(b.width * 96), hPx = Math.round((b.width * 96 * h) / w);
      out.push(new Paragraph({ alignment: AlignmentType.CENTER, keepNext: true, spacing: { before: 120, after: 60 },
        children: [new ImageRun({ type: "png", data, transformation: { width: wPx, height: hPx }, altText: { title: b.caption, description: b.caption, name: path.basename(b.src) } })] }));
      out.push(new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 200 },
        children: [new TextRun({ text: `Figure ${figure}. ${b.caption}`, italics: true, font: FONT, size: SMALL, color: "4A5568" })] }));
    }
  }
  return out;
}

function titlePage(meta) {
  const p = (text, opts = {}) => new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: opts.after ?? 160 },
    children: [new TextRun({ text, font: FONT, size: opts.size || BODY, bold: !!opts.bold, color: opts.color || "1A202C" })] });
  return [
    new Paragraph({ spacing: { before: 2400 }, children: [] }),
    p(meta.title, { size: 64, bold: true, color: ACCENT, after: 200 }),
    p(meta.subtitle, { size: 30, color: "2D3748", after: 900 }),
    p("Final project report", { size: 26, bold: true, after: 500 }),
    ...meta.authors.split(";").map((a) => p(a.trim(), { size: 26 })),
    new Paragraph({ spacing: { after: 500 }, children: [] }),
    p(meta.course, { size: 24 }),
    p(meta.term, { size: 24, after: 500 }),
    new Paragraph({ alignment: AlignmentType.CENTER, children: [new ExternalHyperlink({ link: meta.repo,
      children: [new TextRun({ text: meta.repo, style: "Hyperlink", font: FONT, size: BODY })] })] }),
    new Paragraph({ children: [new PageBreak()] }),
    new Paragraph({ spacing: { after: 240 }, children: [new TextRun({ text: "Table of contents", font: FONT, size: 32, bold: true, color: ACCENT })] }),
    new TableOfContents("Table of contents", { hyperlink: true, headingStyleRange: "1-2" }),
  ];
}

const { meta, blocks } = parse(fs.readFileSync(SRC, "utf8"));
const heading = (size, before, after) => ({ run: { font: FONT, size, bold: true, color: ACCENT },
  paragraph: { spacing: { before, after }, keepNext: true, keepLines: true } });
const doc = new Document({
  creator: meta.authors, title: `${meta.title}: final report`, description: meta.subtitle,
  features: { updateFields: true },
  styles: {
    default: { document: { run: { font: FONT, size: BODY } } },
    paragraphStyles: [
      { id: "Heading1", name: "Heading 1", basedOn: "Normal", next: "Normal", quickFormat: true, ...heading(32, 0, 200), paragraph: { spacing: { before: 0, after: 200 }, keepNext: true, keepLines: true, outlineLevel: 0 } },
      { id: "Heading2", name: "Heading 2", basedOn: "Normal", next: "Normal", quickFormat: true, ...heading(26, 280, 120), paragraph: { spacing: { before: 280, after: 120 }, keepNext: true, keepLines: true, outlineLevel: 1 } },
      { id: "Heading3", name: "Heading 3", basedOn: "Normal", next: "Normal", quickFormat: true, ...heading(23, 200, 80), paragraph: { spacing: { before: 200, after: 80 }, keepNext: true, keepLines: true, outlineLevel: 2 } },
    ],
  },
  numbering: { config: [
    { reference: "bullets", levels: [
      { level: 0, format: LevelFormat.BULLET, text: "•", alignment: AlignmentType.LEFT, style: { paragraph: { indent: { left: 360, hanging: 260 } } } },
      { level: 1, format: LevelFormat.BULLET, text: "–", alignment: AlignmentType.LEFT, style: { paragraph: { indent: { left: 720, hanging: 260 } } } }] },
    { reference: "numbers", levels: [
      { level: 0, format: LevelFormat.DECIMAL, text: "%1.", alignment: AlignmentType.LEFT, style: { paragraph: { indent: { left: 360, hanging: 300 } } } }] },
  ] },
  sections: [{
    properties: { page: { size: { width: 12240, height: 15840 }, margin: { top: 1440, bottom: 1440, left: 1440, right: 1440 } }, titlePage: true },
    footers: {
      default: new Footer({ children: [new Paragraph({ alignment: AlignmentType.CENTER,
        children: [new TextRun({ children: ["InsiderWatch final report · page ", PageNumber.CURRENT], font: FONT, size: SMALL, color: "718096" })] })] }),
      first: new Footer({ children: [new Paragraph({ children: [] })] }),
    },
    children: [...titlePage(meta), new Paragraph({ children: [new PageBreak()] }), ...render(blocks)],
  }],
});
Packer.toBuffer(doc).then((buf) => { fs.writeFileSync(OUT, buf); console.log(`wrote ${OUT} (${(buf.length / 1024).toFixed(0)} KB)`); });
