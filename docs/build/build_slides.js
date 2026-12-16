// Build docs/final_presentation.pptx (run from the repo root):
//   NODE_PATH=<dir with node_modules/pptxgenjs> LOGO=<trimmed logo .png, optional> node docs/build/build_slides.js
// 7 slides, about 5 minutes; NYU violet theme. Every number comes from runs/*.md; the speaker notes carry the
// talking points (target time and speaker first).
const fs = require("fs");
const path = require("path");
const pptxgen = require("pptxgenjs");

const ROOT = process.cwd();
const OUT = path.join(ROOT, "docs/final_presentation.pptx");
const LOGO = process.env.LOGO && fs.existsSync(process.env.LOGO) ? process.env.LOGO : null;
const C = { violet: "57068C", bright: "8900E1", ink: "333333", muted: "6B6B6B", grey: "A6A6A6", card: "F3F0F7", white: "FFFFFF", tint: "D9C2EC" };
const FONT = "Arial";
const W = 13.333, H = 7.5, M = 0.6;
const BAR_H = 1.15;                      // violet title bar
const REPO = "github.com/Vanshika2021/insiderwatch";
const COURSE = "CS-GY 6513 Big Data · Fall 2026";

const pres = new pptxgen();
pres.layout = "LAYOUT_WIDE";
pres.author = "Vanshika Agrawal, Rithwik Amajala, Deeksha Ravishankar";
pres.title = "InsiderWatch: final presentation";
pres.theme = { headFontFace: FONT, bodyFontFace: FONT };

// ---------------------------------------------------------------- logo: same size and position on every slide
const LOGO_H = 0.62, LOGO_X = 0.32, LOGO_Y = H - LOGO_H - 0.18;
function logoSize() {
  if (!LOGO) return null;
  const b = fs.readFileSync(LOGO);
  return { w: (LOGO_H * b.readUInt32BE(16)) / b.readUInt32BE(20), h: LOGO_H };
}
const LS = logoSize();
function logo(slide, onViolet) {
  if (!LS) return;
  if (onViolet) {   // the logo is violet on white: give it a white tile on violet slides so it stays visible
    slide.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: LOGO_X - 0.06, y: LOGO_Y - 0.06, w: LS.w + 0.12, h: LS.h + 0.12, rectRadius: 0.05, fill: { color: C.white }, line: { color: C.white }, objectName: "logo tile" });
  }
  slide.addImage({ path: LOGO, x: LOGO_X, y: LOGO_Y, w: LS.w, h: LS.h, altText: "NYU logo", objectName: "NYU logo" });
}
const FOOT_X = LS ? LOGO_X + LS.w + 0.3 : M;

// ---------------------------------------------------------------- layouts
pres.defineSlideMaster({
  title: "VIOLET", background: { color: C.violet },
  objects: [{ placeholder: { options: { name: "title", type: "title", x: M, y: 1.7, w: W - 2 * M, h: 1.2, fontFace: FONT, fontSize: 54, bold: true, color: C.white, valign: "bottom", align: "left", margin: 0 }, text: "" } }],
});
pres.defineSlideMaster({
  title: "CONTENT", background: { color: C.white },
  objects: [
    { rect: { x: 0, y: 0, w: W, h: BAR_H, fill: { color: C.violet }, line: { color: C.violet } } },
    { placeholder: { options: { name: "title", type: "title", x: M, y: 0, w: W - 2 * M, h: BAR_H, fontFace: FONT, fontSize: 32, bold: true, color: C.white, valign: "middle", align: "left", margin: 0 }, text: "" } },
    { text: { text: COURSE, options: { x: FOOT_X, y: H - 0.5, w: 6, h: 0.3, fontFace: FONT, fontSize: 10, color: C.muted, margin: 0, valign: "middle" } } },
  ],
  slideNumber: { x: W - M - 0.6, y: H - 0.5, w: 0.6, h: 0.3, fontFace: FONT, fontSize: 10, color: C.muted, align: "right", valign: "middle" },
});

// ---------------------------------------------------------------- helpers
const img = (p) => path.join(ROOT, p);
function fitImage(slide, p, x, y, maxW, maxH, alt) {
  const b = fs.readFileSync(img(p)), a = b.readUInt32BE(16) / b.readUInt32BE(20);
  let w = maxW, h = maxW / a;
  if (h > maxH) { h = maxH; w = maxH * a; }
  slide.addImage({ path: img(p), x, y, w, h, altText: alt, objectName: alt });
  return { w, h };
}
function content(title) {
  const s = pres.addSlide({ masterName: "CONTENT" });
  s.addText(title, { placeholder: "title" });
  logo(s, false);
  return s;
}
// a stat card: big violet value, short grey label (beside the value when `inline` gives the value's width)
function stat(slide, value, label, x, y, w, h, opts = {}) {
  slide.addShape(pres.shapes.RECTANGLE, { x, y, w, h, fill: { color: C.card }, line: { color: C.card }, objectName: `card ${label}` });
  const vw = opts.inline;
  if (vw) {
    slide.addText(value, { x: x + 0.25, y, w: vw, h, fontFace: FONT, fontSize: opts.size || 32, bold: true, color: C.violet, margin: 0, valign: "middle", isTextBox: true, objectName: `value ${label}` });
    slide.addText(label, { x: x + 0.35 + vw, y, w: w - vw - 0.6, h, fontFace: FONT, fontSize: 15, color: C.ink, margin: 0, valign: "middle", isTextBox: true, objectName: `label ${label}` });
  } else {
    slide.addText(value, { x: x + 0.25, y: y + 0.15, w: w - 0.5, h: 0.7, fontFace: FONT, fontSize: opts.size || 34, bold: true, color: C.violet, margin: 0, valign: "middle", isTextBox: true, objectName: `value ${label}` });
    slide.addText(label, { x: x + 0.25, y: y + 0.88, w: w - 0.5, h: h - 1.0, fontFace: FONT, fontSize: 14, color: C.ink, margin: 0, valign: "top", isTextBox: true, objectName: `label ${label}` });
  }
}
function heading(slide, text, x, y, w) {
  slide.addText(text, { x, y, w, h: 0.45, fontFace: FONT, fontSize: 20, bold: true, color: C.violet, margin: 0, isTextBox: true, objectName: `heading ${text}` });
}
function bullets(slide, items, x, y, w, h, size = 18) {
  slide.addText(items.map((t, i) => {
    const parts = Array.isArray(t) ? t : [{ text: t }];
    return parts.map((p, j) => ({ text: p.text, options: { bold: !!p.bold, color: p.bold ? C.violet : C.ink, bullet: j === 0 ? { indent: 18 } : undefined, breakLine: j === parts.length - 1 && i < items.length - 1, paraSpaceAfter: 12 } }));
  }).flat(), { x, y, w, h, fontFace: FONT, fontSize: size, valign: "top", margin: 0, isTextBox: true, objectName: "bullets" });
}
const notes = (slide, lines) => slide.addNotes(lines.join("\n"));

// ---------------------------------------------------------------- 1. title + team
{
  const s = pres.addSlide({ masterName: "VIOLET" });
  s.addText("InsiderWatch", { placeholder: "title" });
  s.addText("A big data pipeline for surveillance of corporate insider trading", { x: M, y: 3.0, w: 12, h: 0.55, fontFace: FONT, fontSize: 24, color: C.white, margin: 0, isTextBox: true, objectName: "subtitle" });
  s.addText("NYU Tandon School of Engineering · CS-GY 6513 Big Data · Fall 2026", { x: M, y: 3.6, w: 12, h: 0.4, fontFace: FONT, fontSize: 16, color: C.tint, margin: 0, isTextBox: true, objectName: "course" });
  const team = [["Vanshika Agrawal", "va2652", "Pipeline, MapReduce, alerts, analyses"],
    ["Rithwik Amajala", "sa9880", "Tests, ML model, SEC-case fixes, LLM run"],
    ["Deeksha Ravishankar", "dr3956", "Dashboard, Kafka stream, LLM pipeline"]];
  const cw = (W - 2 * M - 2 * 0.3) / 3;
  team.forEach(([name, id, built], i) => {
    const x = M + i * (cw + 0.3);
    s.addText([{ text: `${name} (${id})`, options: { bold: true, fontSize: 18, color: C.white, breakLine: true } },
      { text: built, options: { fontSize: 14, color: C.tint } }],
      { x, y: 4.45, w: cw, h: 0.95, fontFace: FONT, margin: 0, valign: "top", paraSpaceAfter: 4, isTextBox: true, objectName: `team ${name}` });
  });
  s.addText(REPO, { x: FOOT_X, y: H - 0.5, w: 6, h: 0.3, fontFace: FONT, fontSize: 12, color: C.white, margin: 0, valign: "middle", hyperlink: { url: `https://${REPO}` }, isTextBox: true, objectName: "repo" });
  logo(s, true);
  notes(s, ["~20 s",
    "- Who we are; each column says who built what",
    "- Slides take about five minutes; most of our slot is the live demo and questions",
    "- Repo link at the bottom: code, run write-ups, report",
    "- The question: using only public SEC data, do insiders trade ahead of big company news, better than chance?"]);
}

// ---------------------------------------------------------------- 2. problem + objectives
{
  const s = content("Do insiders trade ahead of big news?");
  s.addText("Insiders must report every trade on SEC Form 4. Trading on non-public news is illegal, but the evidence is spread across millions of filings and prices.",
    { x: M, y: 1.45, w: W - 2 * M, h: 0.85, fontFace: FONT, fontSize: 18, color: C.ink, margin: 0, valign: "top", isTextBox: true, objectName: "problem" });
  const goals = [["Ingest", "11 years of SEC and price data into HDFS"], ["Label", "routine vs opportunistic insiders (MapReduce)"],
    ["Link and score", "each trade to the next 8-K"], ["Test", "timing vs random dates; real SEC cases"],
    ["Stream", "score trades live with Kafka"], ["Serve", "8-K labels by an LLM, plus a dashboard"]];
  const cw = (W - 2 * M - 2 * 0.3) / 3, ch = 1.65;
  goals.forEach(([head, text], i) => {
    const x = M + (i % 3) * (cw + 0.3), y = 2.5 + Math.floor(i / 3) * (ch + 0.3);
    s.addShape(pres.shapes.RECTANGLE, { x, y, w: cw, h: ch, fill: { color: C.card }, line: { color: C.card }, objectName: `goal ${head}` });
    s.addShape(pres.shapes.OVAL, { x: x + 0.3, y: y + 0.3, w: 0.5, h: 0.5, fill: { color: C.violet }, line: { color: C.violet }, objectName: `goal number ${i + 1}` });
    s.addText(String(i + 1), { x: x + 0.3, y: y + 0.3, w: 0.5, h: 0.5, fontFace: FONT, fontSize: 16, bold: true, color: C.white, align: "center", valign: "middle", margin: 0, isTextBox: true, objectName: `goal number text ${i + 1}` });
    s.addText(head, { x: x + 0.95, y: y + 0.3, w: cw - 1.2, h: 0.5, fontFace: FONT, fontSize: 20, bold: true, color: C.violet, valign: "middle", margin: 0, isTextBox: true, objectName: `goal head ${head}` });
    s.addText(text, { x: x + 0.3, y: y + 0.95, w: cw - 0.6, h: ch - 1.05, fontFace: FONT, fontSize: 15, color: C.ink, valign: "top", margin: 0, isTextBox: true, objectName: `goal text ${head}` });
  });
  notes(s, ["~40 s",
    "- Form 4: every insider trade is public within 2 business days",
    "- Hard part: linking trades to later company news and judging whether the timing is unusual, across millions of records",
    "- Six goals, left to right: ingest, label insiders, link and score trades, test against chance and real SEC cases, stream live, serve on a dashboard",
    "- Data: 44 quarters of Form 3/4/5 data sets, EDGAR 8-K indexes and item codes, Stooq daily prices",
    "- Framing: every alert means \"worth review\", never proof of wrongdoing"]);
}

// ---------------------------------------------------------------- 3. architecture + data
{
  const s = content("Architecture and data at scale");
  const steps = [["SEC + price data", "Form 4 · EDGAR 8-Ks · Stooq prices"], ["HDFS raw zone", "read-only, one copy"],
    ["Spark: silver tables", "PySpark on YARN"], ["Gold: scores & tests", "MapReduce · Spark ML"],
    ["Dashboard / Kafka stream", "Streamlit · Kafka + Structured Streaming"]];
  const gap = 0.42, bw = (W - 2 * M - 4 * gap) / 5, by = 1.7, bh = 1.9;
  steps.forEach(([box, tools], i) => {
    const x = M + i * (bw + gap);
    s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y: by, w: bw, h: bh, rectRadius: 0.08, fill: { color: C.violet }, line: { color: C.violet }, objectName: `flow box ${box}` });
    s.addText(box, { x: x + 0.12, y: by, w: bw - 0.24, h: bh, fontFace: FONT, fontSize: 22, bold: true, color: C.white, align: "center", valign: "middle", margin: 0, isTextBox: true, objectName: `flow text ${box}` });
    s.addText(tools, { x, y: by + bh + 0.12, w: bw, h: 0.65, fontFace: FONT, fontSize: 13, color: C.muted, align: "center", valign: "top", margin: 0, isTextBox: true, objectName: `flow tools ${box}` });
    if (i < steps.length - 1) {
      s.addShape(pres.shapes.RIGHT_ARROW, { x: x + bw + 0.07, y: by + bh / 2 - 0.16, w: gap - 0.14, h: 0.32, fill: { color: C.grey }, line: { color: C.grey }, objectName: `flow arrow ${i + 1}` });
    }
  });
  const cw = (W - 2 * M - 3 * 0.3) / 4;
  [["1.25M", "insider trades"], ["800K", "8-K filings"], ["17.3M", "daily prices"], ["36 min", "2015–2025 full run on YARN"]]
    .forEach(([v, l], i) => stat(s, v, l, M + i * (cw + 0.3), 4.85, cw, 1.75));
  notes(s, ["~60 s",
    "- Left to right: public SEC and price data → read-only raw zone on HDFS (one copy, ~14.6 GB) → Spark cleans into silver tables → gold scores and tests → dashboard and Kafka stream",
    "- Silver: 1.25M open-market trades, 800K 8-Ks with item codes, 17.3M daily closes",
    "- MapReduce (Hadoop Streaming) labels 210K insider-years routine vs opportunistic; 0 mismatches against a Spark SQL recheck",
    "- Gold: abnormal returns (stock minus SPY), each trade linked to the next 8-K within 30 trading days",
    "- Material 8-K: top 10% of 5-day moves (|ar_5| ≥ 16.6%)",
    "- Whole 2015–2025 run: 36 minutes on YARN; detailed diagram is in the report",
    "- Cluster rules that shaped the code: 3 GiB memory per user on the master, client deploy mode"]);
}

// ---------------------------------------------------------------- 4. key results
{
  const s = content("Key results");
  s.addText("Real trades point the same way as the next big news more often than chance", { x: M, y: 1.4, w: 6.6, h: 0.8, fontFace: FONT, fontSize: 20, bold: true, color: C.violet, margin: 0, valign: "top", isTextBox: true, objectName: "chart title" });
  s.addChart(pres.charts.BAR, [{ name: "Direction match", labels: ["Real trades", "Same trades, random dates"], values: [51.7, 44.2] }], {
    x: M, y: 2.3, w: 6.6, h: 4.35, barDir: "col", chartColors: [C.violet, C.grey], barGapWidthPct: 60,
    showValue: true, dataLabelPosition: "outEnd", dataLabelFormatCode: '0.0"%"', dataLabelFontFace: FONT, dataLabelFontSize: 18, dataLabelFontBold: true, dataLabelColor: C.ink,
    catAxisLabelFontFace: FONT, catAxisLabelFontSize: 14, catAxisLabelColor: C.ink, catAxisLineShow: false,
    valAxisHidden: true, valAxisMinVal: 0, valAxisMaxVal: 60, valGridLine: { style: "none" }, catGridLine: { style: "none" }, showLegend: false,
    objectName: "direction match chart", altText: "Direction match: real trades 51.7% vs random dates 44.2%",
  });
  const x = M + 6.6 + 0.45, cw = W - M - x;
  stat(s, "3,176", "strong alerts in 1,895 filings, out of 1.21M trades", x, 1.45, cw, 1.6);
  heading(s, "Real SEC cases", x, 3.3, cw);
  bullets(s, [
    [{ text: "Ontrak: ", bold: true }, { text: "all 180 sales found; flagged by the young-plan review flag" }],
    [{ text: "Comtech, DWAC: ", bold: true }, { text: "no Form 4 trades to find" }],
  ], x, 3.85, cw, 2.75, 17);
  notes(s, ["~60 s",
    "- Placebo test: every cluster of trades moved to a random date, 100 times, same issuer and direction",
    "- When a material 8-K follows, real trades are on the right side 51.7% vs 44.2% (clustered z = +12.6)",
    "- Real trades are followed by big news less often (5.4% vs 6.7%): blackout windows",
    "- Strong alert = rule score ≥ 70 and ML score ≥ 95: 3,176 of 1.21M trades, a short review list",
    "- Ontrak (Peizer): every sale found, starting a day after his 10b5-1 plan; no price data, so only the review flag catches him",
    "- Comtech, DWAC: the trades were never on Form 4",
    "- Routine vs opportunistic label did not predict returns (in the report)",
    "- Real edge in aggregate, weak for any single trade"]);
}

// ---------------------------------------------------------------- 5. streaming + LLM
{
  const s = content("Add-ons: live streaming and LLM labels");
  const cw = (W - 2 * M - 0.5) / 2, ch = 1.45;
  [["Kafka + Spark Structured Streaming", M, [["93.6%", "of trades get the same score live as in batch"], ["36 / 37", "batch alerts also fire live"]]],
    ["LLM labels (Gemini, 300 8-Ks)", M + cw + 0.5, [["93%", "event type matches SEC item codes"], ["89%", "agreement with Claude labels (two models, not accuracy)"]]]]
    .forEach(([head, x, stats]) => {
      heading(s, head, x, 1.5, cw);
      stats.forEach(([v, l], i) => stat(s, v, l, x, 2.1 + i * (ch + 0.25), cw, ch, { inline: 2.0, size: 34 }));
    });
  notes(s, ["~40 s",
    "- Kafka replays March 2025: each trade is scored when it is filed, updated when the 8-K's move is known (median 18 days later)",
    "- At filing no trade can reach the alert line: half the points need the 8-K",
    "- LLM: no GPU on Dataproc, so 300 sampled 8-Ks went to the Gemini API ($0, free tier)",
    "- Live vs batch: same linked 8-K for 98.7%; differences come from late Form 4 filings and frozen size history",
    "- Event type matches SEC item codes 93%; the 89% is agreement with a second model, not accuracy",
    "- Sentiment and materiality are weak: barely above always answering \"neutral\" and \"no\""]);
}

// ---------------------------------------------------------------- 6. challenges + changes
{
  const s = content("Challenges and changes from the proposal");
  const cw = (W - 2 * M - 0.5) / 2, y = 1.5, h = 4.9;
  const cols = [["Challenges", [
    [{ text: "3 GiB memory per user: ", bold: true }, { text: "heavy jobs moved to YARN" }],
    [{ text: "No prices for delisted firms: ", bold: true }, { text: "about 26% of trades" }],
    [{ text: "Lot weighting: ", bold: true }, { text: "tests clustered by company" }],
    [{ text: "Small files on HDFS: ", bold: true }, { text: "combined before loading" }]]],
  ["Changes from the proposal", [
    [{ text: "LLM on 300 filings: ", bold: true }, { text: "no GPU" }],
    [{ text: "75 Claude reference labels, ", bold: true }, { text: "not 200 hand labels" }],
    [{ text: "raw/ zone ", bold: true }, { text: "used as the bronze layer" }],
    [{ text: "Parquet kept: ", bold: true }, { text: "Iceberg's gain came from file layout" }]]]];
  cols.forEach(([head, items], i) => {
    const x = M + i * (cw + 0.5);
    s.addShape(pres.shapes.RECTANGLE, { x, y, w: cw, h, fill: { color: C.card }, line: { color: C.card }, objectName: `card ${head}` });
    heading(s, head, x + 0.35, y + 0.3, cw - 0.7);
    bullets(s, items, x + 0.35, y + 0.95, cw - 0.7, h - 1.2, 21);
  });
  notes(s, ["~40 s",
    "- 3 GiB per-user cap on the master killed several drivers → YARN client mode, small drivers",
    "- Stooq has no prices for delisted firms: our biggest blind spot (Ontrak)",
    "- Counting every lot overstated confidence about 4× → cluster by issuer and day",
    "- HDFS is slow with many small files: 13,343 price files took 79 minutes to copy in the space test",
    "- LLM on a 300-filing sample (no GPU); reference labels from a second model because of time",
    "- raw/ already gives bronze lineage; Iceberg tested, Parquet kept",
    "- Iceberg test: trade_returns went from 5,632 small Parquet files to 44; the speed-up came from that compaction"]);
}

// ---------------------------------------------------------------- 7. demo divider
{
  const s = pres.addSlide({ masterName: "VIOLET" });
  s.addText("Live demo", { placeholder: "title" });
  s.addText("Dashboard  ·  Kafka live stream", { x: M, y: 3.0, w: 12, h: 0.6, fontFace: FONT, fontSize: 24, color: C.tint, margin: 0, isTextBox: true, objectName: "demo parts" });
  logo(s, true);
  notes(s, ["~10 s",
    "- Dashboard first (already open), then the Kafka tmux window",
    "- If anything fails: dashboard screenshots in runs/dashboard/ and the recorded Kafka GIF",
    "- Order and backups: docs/presentation_outline.md"]);
}

// pptxgenjs writes a second <a:pPr> (with buNone) before every run after the first in a paragraph. That is not valid
// OOXML and makes viewers drop the paragraph's bullet, so remove those mid-paragraph pPr elements.
async function fixMidParagraphPPr(file) {
  const JSZip = require("jszip");
  const zip = await JSZip.loadAsync(fs.readFileSync(file));
  let n = 0;
  for (const name of Object.keys(zip.files).filter((f) => /^ppt\/slides\/slide\d+\.xml$/.test(f))) {
    const xml = await zip.file(name).async("string");
    zip.file(name, xml.replace(/(<\/a:r>)<a:pPr\b[^>]*>(?:(?!<\/a:pPr>).)*<\/a:pPr>/g, (m, r) => { n++; return r; }));
  }
  fs.writeFileSync(file, await zip.generateAsync({ type: "nodebuffer", compression: "DEFLATE" }));
  return n;
}

pres.writeFile({ fileName: OUT }).then(async () => console.log(`wrote ${OUT} (logo: ${LOGO ? "yes" : "no"}; removed ${await fixMidParagraphPPr(OUT)} stray pPr)`));
