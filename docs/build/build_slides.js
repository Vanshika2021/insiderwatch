// Build docs/final_presentation.pptx (run from the repo root):
//   NODE_PATH=<dir with node_modules/pptxgenjs> node docs/build/build_slides.js
// Every number on the slides comes from runs/*.md; the speaker notes carry the talking points.
const fs = require("fs");
const path = require("path");
const pptxgen = require("pptxgenjs");

const ROOT = process.cwd();
const OUT = path.join(ROOT, "docs/final_presentation.pptx");
const C = { navy: "14213D", navy2: "22335C", amber: "FCA311", ink: "1A202C", muted: "5A6578", light: "EEF1F6", white: "FFFFFF", rule: "D5DBE5" };
const HEAD = "Cambria", BODY = "Calibri";
const W = 13.333, H = 7.5, M = 0.6;
const REPO = "github.com/Vanshika2021/insiderwatch";

const pres = new pptxgen();
pres.layout = "LAYOUT_WIDE";
pres.author = "Vanshika Agrawal, Deeksha Ravishankar, Rithwik Amajala";
pres.title = "InsiderWatch: final presentation";
pres.theme = { headFontFace: HEAD, bodyFontFace: BODY };

// ---------------------------------------------------------------- layouts
pres.defineSlideMaster({
  title: "DARK", background: { color: C.navy },
  objects: [{ placeholder: { options: { name: "title", type: "title", x: M, y: 2.3, w: W - 2 * M, h: 1.3, fontFace: HEAD, fontSize: 54, bold: true, color: C.white, valign: "bottom", align: "left", margin: 0 }, text: "" } }],
});
pres.defineSlideMaster({
  title: "CONTENT", background: { color: C.white },
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: M, y: 0.82, w: W - 2 * M, h: 0.85, fontFace: HEAD, fontSize: 34, bold: true, color: C.navy, valign: "top", align: "left", margin: 0 }, text: "" } },
    { text: { text: "InsiderWatch · CS-GY 6513 Big Data · Fall 2026", options: { x: M, y: H - 0.45, w: 7, h: 0.3, fontFace: BODY, fontSize: 10, color: C.muted, margin: 0 } } },
  ],
  slideNumber: { x: W - M - 0.6, y: H - 0.45, w: 0.6, h: 0.3, fontFace: BODY, fontSize: 10, color: C.muted, align: "right" },
});

// ---------------------------------------------------------------- helpers
const img = (p) => path.join(ROOT, p);
function pngAspect(p) { const b = fs.readFileSync(img(p)); return b.readUInt32BE(16) / b.readUInt32BE(20); }
function fitImage(slide, p, x, y, maxW, maxH, opts = {}) {
  const a = pngAspect(p);
  let w = maxW, h = maxW / a;
  if (h > maxH) { h = maxH; w = maxH * a; }
  slide.addImage({ path: img(p), x: x + (opts.center === false ? 0 : (maxW - w) / 2), y, w, h, altText: opts.alt || path.basename(p), objectName: opts.name || path.basename(p) });
  return { w, h };
}
// the deck's motif: an amber "phase tag" above each content title
function tag(slide, text) {
  slide.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: M, y: 0.38, w: 0.2 + 0.105 * text.length, h: 0.34, rectRadius: 0.08, fill: { color: C.amber }, line: { color: C.amber }, objectName: "phase tag" });
  slide.addText(text, { x: M, y: 0.38, w: 0.2 + 0.105 * text.length, h: 0.34, fontFace: BODY, fontSize: 12, bold: true, color: C.navy, align: "center", valign: "middle", margin: 0, isTextBox: true, objectName: "phase tag text" });
}
function content(title, tagText) {
  const s = pres.addSlide({ masterName: "CONTENT" });
  s.addText(title, { placeholder: "title" });
  if (tagText) tag(s, tagText);
  return s;
}
function bullets(slide, items, x, y, w, h, size = 18) {
  slide.addText(items.map((t, i) => {
    const parts = Array.isArray(t) ? t : [{ text: t }];
    return parts.map((p, j) => ({ text: p.text, options: { bold: !!p.bold, color: p.color || C.ink, bullet: j === 0 ? { indent: 18 } : undefined, breakLine: j === parts.length - 1 && i < items.length - 1, paraSpaceAfter: 10 } }));
  }).flat(), { x, y, w, h, fontFace: BODY, fontSize: size, valign: "top", margin: 0, isTextBox: true, objectName: "bullets" });
}
function stat(slide, value, label, x, y, w, opts = {}) {
  const h = opts.h || 1.75, size = opts.size || 40, vh = size >= 40 ? 0.85 : 0.65;
  slide.addShape(pres.shapes.RECTANGLE, { x, y, w, h, fill: { color: opts.fill || C.light }, line: { color: opts.fill || C.light }, objectName: `stat card ${label}` });
  if (opts.inline) {   // value on the left, label beside it
    const vw = opts.inline;
    slide.addText(value, { x: x + 0.25, y, w: vw, h, fontFace: HEAD, fontSize: size, bold: true, color: opts.color || C.navy, margin: 0, valign: "middle", isTextBox: true, objectName: `stat ${label}` });
    slide.addText(label, { x: x + 0.35 + vw, y, w: w - vw - 0.6, h, fontFace: BODY, fontSize: 14, color: C.muted, margin: 0, valign: "middle", isTextBox: true, objectName: `stat label ${label}` });
    return;
  }
  slide.addText(value, { x: x + 0.25, y: y + 0.15, w: w - 0.5, h: vh, fontFace: HEAD, fontSize: size, bold: true, color: opts.color || C.navy, margin: 0, valign: "middle", isTextBox: true, objectName: `stat ${label}` });
  slide.addText(label, { x: x + 0.25, y: y + 0.2 + vh, w: w - 0.5, h: h - vh - 0.3, fontFace: BODY, fontSize: 14, color: C.muted, margin: 0, valign: "top", isTextBox: true, objectName: `stat label ${label}` });
}
const caption = (slide, text, x, y, w) => slide.addText(text, { x, y, w, h: 0.35, fontFace: BODY, fontSize: 12, italic: true, color: C.muted, margin: 0, isTextBox: true, objectName: "caption" });

// ---------------------------------------------------------------- 1. title
{
  const s = pres.addSlide({ masterName: "DARK" });
  s.addText("InsiderWatch", { placeholder: "title" });
  s.addText("A big data pipeline for surveillance of corporate insider trading", { x: M, y: 3.75, w: 11, h: 0.6, fontFace: BODY, fontSize: 24, color: C.amber, margin: 0, isTextBox: true, objectName: "subtitle" });
  s.addText([
    { text: "Vanshika Agrawal (va2652)   ·   Deeksha Ravishankar (dr3956)   ·   Rithwik Amajala (sa9880)", options: { breakLine: true } },
    { text: "CS-GY 6513 Big Data, Section C · Prof. Amit Patel · Fall 2026", options: { breakLine: true } },
    { text: REPO, options: { color: C.amber, hyperlink: { url: `https://${REPO}` } } },
  ], { x: M, y: 4.75, w: 12, h: 1.3, fontFace: BODY, fontSize: 18, color: C.white, margin: 0, paraSpaceAfter: 6, isTextBox: true, objectName: "authors" });
  s.addNotes("About 30 seconds. Introduce the three of us and the question: using only public SEC data, can we find insider trades that come right before big company news, and does the timing beat chance? Everything we show is in the repo; the report has the details.");
}

// ---------------------------------------------------------------- 2. team
{
  const s = content("Who built what", "Team");
  const people = [
    ["Vanshika Agrawal", "va2652", ["Data download and HDFS layout", "Spark cleaning, MapReduce labels, returns and alerts (Phases 1–4)", "Full 2015–2025 run on YARN (Phase 7)", "Analyses 5a–5e, 5g; space test and Iceberg (Phase 9)"]],
    ["Deeksha Ravishankar", "dr3956", ["Streamlit dashboard and architecture diagram", "Kafka live replay, run on the cluster (Phase 8)", "LLM labelling pipeline for 8-Ks (Phase 10)"]],
    ["Rithwik Amajala", "sa9880", ["Unit tests", "Trade-time ML model (Phase 6)", "SEC-case gap fixes: second price source, campaigns (Phase 5f)", "LLM labelling run and evaluation (Phase 10)"]],
  ];
  const cw = (W - 2 * M - 2 * 0.35) / 3;
  people.forEach(([name, id, items], i) => {
    const x = M + i * (cw + 0.35), y = 2.0;
    s.addShape(pres.shapes.RECTANGLE, { x, y, w: cw, h: 4.6, fill: { color: C.light }, line: { color: C.light }, objectName: `card ${name}` });
    s.addShape(pres.shapes.OVAL, { x: x + 0.3, y: y + 0.3, w: 0.62, h: 0.62, fill: { color: C.navy }, line: { color: C.navy }, objectName: `initials circle ${name}` });
    s.addText(name.split(" ").map((p) => p[0]).join(""), { x: x + 0.3, y: y + 0.3, w: 0.62, h: 0.62, fontFace: HEAD, fontSize: 18, bold: true, color: C.amber, align: "center", valign: "middle", margin: 0, isTextBox: true, objectName: `initials ${name}` });
    s.addText([{ text: name, options: { bold: true, fontSize: 20, color: C.navy, breakLine: true } }, { text: id, options: { fontSize: 14, color: C.muted } }],
      { x: x + 1.1, y: y + 0.25, w: cw - 1.3, h: 0.8, fontFace: BODY, margin: 0, valign: "middle", isTextBox: true, objectName: `name ${name}` });
    bullets(s, items, x + 0.3, y + 1.3, cw - 0.6, 3.1, 15);
  });
  s.addNotes("About 30 seconds. Each of us owned parts end to end; the split is from our git history (pull requests #1–#10). We all ran jobs on the shared Dataproc cluster and reviewed each other's pull requests. In Q&A, whoever built a part answers first, but the crib sheet lets any of us answer about any phase.");
}

// ---------------------------------------------------------------- 3. objectives
{
  const s = content("Do insiders trade ahead of big news?", "Objectives");
  const goals = [
    ["Ingest", "11 years of SEC Form 4, 8-K and price data into HDFS; clean with Spark"],
    ["Label", "Routine vs opportunistic insiders with a MapReduce job"],
    ["Link and score", "Each trade to the next 8-K within 30 trading days, with a rule and an ML score"],
    ["Test", "Insider timing vs 100 random-date placebos; real SEC enforcement cases"],
    ["Stream", "Replay filings through Kafka; score trades live with Spark Streaming"],
    ["Serve", "A dashboard for review, plus LLM labels for a sample of 8-Ks"],
  ];
  const cw = (W - 2 * M - 2 * 0.35) / 3, ch = 2.15;
  goals.forEach(([head, text], i) => {
    const x = M + (i % 3) * (cw + 0.35), y = 2.0 + Math.floor(i / 3) * (ch + 0.3);
    s.addShape(pres.shapes.RECTANGLE, { x, y, w: cw, h: ch, fill: { color: C.light }, line: { color: C.light }, objectName: `goal card ${head}` });
    s.addShape(pres.shapes.OVAL, { x: x + 0.3, y: y + 0.3, w: 0.55, h: 0.55, fill: { color: C.amber }, line: { color: C.amber }, objectName: `goal number ${i + 1}` });
    s.addText(String(i + 1), { x: x + 0.3, y: y + 0.3, w: 0.55, h: 0.55, fontFace: HEAD, fontSize: 18, bold: true, color: C.navy, align: "center", valign: "middle", margin: 0, isTextBox: true, objectName: `goal number text ${i + 1}` });
    s.addText(head, { x: x + 1.05, y: y + 0.3, w: cw - 1.3, h: 0.55, fontFace: HEAD, fontSize: 20, bold: true, color: C.navy, valign: "middle", margin: 0, isTextBox: true, objectName: `goal head ${head}` });
    s.addText(text, { x: x + 0.3, y: y + 1.0, w: cw - 0.6, h: ch - 1.15, fontFace: BODY, fontSize: 16, color: C.ink, valign: "top", margin: 0, isTextBox: true, objectName: `goal text ${head}` });
  });
  s.addNotes("About 45 seconds. Insiders must report every trade on Form 4; trading on non-public news is illegal. The SEC cross-references trades with company news. We built that as a reproducible pipeline on public data. Six goals, all delivered; the changes from our proposal are on the challenges slide. Every alert means 'worth review', never proof of wrongdoing.");
}

// ---------------------------------------------------------------- 4. architecture
{
  const s = content("Architecture: raw → silver → gold → serving", "Architecture");
  fitImage(s, "docs/architecture.png", M, 1.9, W - 2 * M, 4.85, { alt: "InsiderWatch architecture diagram" });
  s.addNotes("About 1 minute. Public sources land in a read-only raw zone on HDFS (one copy, about 14.6 GB). Spark on YARN cleans them into silver tables: 1.25M trades, 800k 8-Ks, 17.3M prices. Hadoop Streaming MapReduce labels insiders. Spark computes returns and alerts into gold. From gold: the analyses, the ML model, the dashboard export, and the Kafka replay with Spark Structured Streaming. Two cluster rules shaped everything: a 3 GiB per-user memory cap on the master, and client deploy mode.");
}

// ---------------------------------------------------------------- 5. data at scale
{
  const s = content("Eleven years of filings, cleaned and linked", "Phases 1–3, 7");
  const cw = (W - 2 * M - 3 * 0.3) / 4;
  [["1.25M", "open-market insider purchases and sales (silver_trades)"], ["800K", "8-K filings with SEC item codes (silver_events)"],
    ["17.3M", "daily closes for 10,869 tickers (silver_prices)"], ["210K", "insider-year routine / opportunistic labels from MapReduce"]]
    .forEach(([v, l], i) => stat(s, v, l, M + i * (cw + 0.3), 2.05, cw, { h: 1.95 }));
  bullets(s, [
    [{ text: "Abnormal returns ", bold: true }, { text: "(stock minus SPY) after 430,401 priced 8-Ks and after every trade" }],
    [{ text: "Full 2015–2025 run on YARN in 35 min 49 s; ", bold: true }, { text: "the MapReduce labels match an independent Spark SQL recomputation with 0 mismatches" }],
    [{ text: "Data quality fixes: ", bold: true }, { text: "an SEC column added in 2023, typo dates (year 0025), split-adjusted prices flagged instead of dropped" }],
  ], M, 4.4, W - 2 * M, 2.3, 18);
  s.addNotes("About 1 minute. Phase 1: Spark joins the Form 4 tables into one row per open-market trade and maps companies to tickers. Phase 2: the MapReduce job follows Cohen, Malloy and Pomorski: routine if the insider traded in the same calendar month in each of the last three years. Phase 3: every 8-K with item codes, and abnormal returns. A material 8-K is the top 10% of 5-day moves, |ar_5| at least 16.6%. Phase 7 ran all of it for 2015–2025 on YARN.");
}

// ---------------------------------------------------------------- 6. alerts + timing test
{
  const s = content("When big news follows, insiders are on the right side", "Phases 4, 5c");
  stat(s, "51.7%", "of real trades match the direction of the next material 8-K", M, 2.0, 3.6, { h: 1.55, size: 34 });
  stat(s, "44.2%", "for the same trades moved to 100 random dates (clustered z = +12.6)", M, 3.62, 3.6, { h: 1.55, size: 34, color: C.muted });
  stat(s, "3,176", "strong alerts in 1,895 filings, out of 1.21M trades", M, 5.24, 3.6, { h: 1.55, size: 34 });
  fitImage(s, "runs/phase5c_chart.png", 4.55, 2.0, W - M - 4.55, 4.45, { alt: "Real direction-match rate vs 100 placebo runs" });
  caption(s, "Direction match: real trades (blue line) vs 100 random-date placebo runs", 4.55, 6.55, W - M - 4.55);
  s.addNotes("About 1 minute 15 seconds. Phase 4 links each trade to the company's next 8-K within 30 trading days and scores it: up to 40 points for a material 8-K in the trade's direction, plus timing, size, role, history and 10b5-1 plan; and an Isolation Forest anomaly score. A strong alert needs rule score 70 or more and ML score 95 or more. Phase 5c asks whether real timing beats chance: we move each cluster of trades to a random date 100 times. Real trades are followed by a material 8-K less often (5.4% vs 6.7%: blackout windows), but when one follows, they are on the right side 51.7% vs 44.2%. That edge is real in aggregate and weak for any single trade.");
}

// ---------------------------------------------------------------- 7. what insiders' trades tell us
{
  const s = content("What the trades say: blackout windows, not labels", "Phases 5a, 5b, 5g");
  fitImage(s, "runs/phase5g_earnings.png", M, 1.95, 7.3, 4.5, { alt: "Trading activity around earnings vs random dates", center: false });
  caption(s, "Trading around earnings vs random dates (1 = chance)", M, 5.75, 7.3);
  bullets(s, [
    [{ text: "Blackout windows: ", bold: true }, { text: "non-plan insiders make 11% of their trades in the 20 trading days before earnings, vs 33% by chance" }],
    [{ text: "Routine vs opportunistic: ", bold: true }, { text: "no difference in later returns (spread −0.00% a month for purchases)" }],
    [{ text: "10b5-1 plans after 2023: ", bold: true }, { text: "edge +7.9 → +3.0 pp per trade, but not significant with companies weighted equally" }],
  ], 8.2, 2.0, W - M - 8.2, 4.7, 17);
  s.addNotes("About 1 minute. The classic routine vs opportunistic result did not replicate with any benchmark or with portfolios. Blackout windows show up directly: non-plan trades drop to a third of the chance rate before earnings and double just after. Plan trades are flatter, because plans may trade during blackouts. The 10b5-1 edge fell after the 2023 cooling-off rule when every trade counts, but with each company counted once the drop (−3.1 pp) is not significant: a few heavy sellers drove it.");
}

// ---------------------------------------------------------------- 8. SEC cases + ML
{
  const s = content("Real SEC cases, and predicting news at trade time", "Phases 5d, 5f, 6");
  s.addText("SEC enforcement cases", { x: M, y: 2.0, w: 5.6, h: 0.45, fontFace: HEAD, fontSize: 20, bold: true, color: C.navy, margin: 0, isTextBox: true, objectName: "cases head" });
  bullets(s, [
    [{ text: "Ontrak (Peizer): ", bold: true }, { text: "all 180 sale lots found ($30.3M), starting one day after his 10b5-1 plan. Flagged by the young-plan review flag, not as a strong alert: Ontrak has no price data" }],
    [{ text: "Comtech, DWAC: ", bold: true }, { text: "no Form 4 trades near the news, so Form 4 data can't catch them" }],
  ], M, 2.6, 5.6, 1.8, 16);
  fitImage(s, "runs/phase5f_cases.png", M, 4.45, 5.6, 2.3, { alt: "Ontrak and Comtech case timelines", center: false });
  s.addText("Trade-time model (GBT, test 2023–2025)", { x: 6.7, y: 2.0, w: W - M - 6.7, h: 0.45, fontFace: HEAD, fontSize: 20, bold: true, color: C.navy, margin: 0, isTextBox: true, objectName: "ml head" });
  stat(s, "0.79", "ROC-AUC", 6.7, 2.6, 1.9, { h: 1.45, size: 34 });
  stat(s, "4×", "base rate in its top 5%", 8.75, 2.6, 1.9, { h: 1.45, size: 34 });
  s.addText("Mostly predicts the stock's volatility and news calendar, not insider knowledge.",
    { x: 10.85, y: 2.6, w: W - M - 10.85, h: 1.45, fontFace: BODY, fontSize: 13, color: C.ink, margin: 0, valign: "top", isTextBox: true, objectName: "ml note" });
  fitImage(s, "runs/phase6_chart.png", 6.7, 4.25, W - M - 6.7, 2.45, { alt: "Precision among the top k% of test trades" });
  s.addNotes("About 1 minute. We looked up three public SEC cases. Peizer is in our data: we find every lot, but Ontrak has no prices in Stooq or Yahoo, so we can't score his 8-Ks as material. Only our separate young-plan review flag surfaces him. The other two people never filed Form 4 trades near the news. Phase 6: a leak-free model that predicts, at filing time, whether favorable material news follows. ROC-AUC 0.79 and about 4 times the base rate in the top 5%. Its top features are volatility, share price and the earnings calendar. Useful to order a review queue, not evidence.");
}

// ---------------------------------------------------------------- 9. stream + LLM
{
  const s = content("Live scoring with Kafka, and LLM labels for 8-Ks", "Phases 8, 10");
  const cw = (W - 2 * M - 0.5) / 2;
  [["Kafka + Spark Structured Streaming", M, [["93.6%", "of 10,449 replayed trades get the same final score live as in batch"], ["36 / 37", "batch alerts also crossed the alert line live"], ["18 days", "median wait from filing to the 8-K update"]]],
    ["LLM labels (Gemini, 300 sampled 8-Ks)", M + cw + 0.5, [["93%", "event type matches the SEC item codes"], ["89%", "agreement with Claude reference labels (two models, not accuracy)"], ["$0", "free tier; about $0.21 at paid prices"]]]]
    .forEach(([head, x, stats]) => {
      s.addText(head, { x, y: 1.95, w: cw, h: 0.45, fontFace: HEAD, fontSize: 20, bold: true, color: C.navy, margin: 0, isTextBox: true, objectName: `head ${head}` });
      stats.forEach(([v, l], i) => stat(s, v, l, x, 2.55 + i * 1.42, cw, { h: 1.27, size: 32, inline: 1.85 }));
    });
  s.addNotes("About 1 minute. Phase 8 replays March 2025 through Kafka at a few seconds per simulated day. Each trade is scored when it is filed, and the score is updated when the next 8-K's 5-day move is known. At filing time no trade can reach the alert line, because 50 of the 100 points need the 8-K. Live and batch agree for 93.6% of trades. Phase 10: there is no GPU on Dataproc, so instead of an open model on all 800k 8-Ks we sent a stratified sample of 300 to the Gemini API. Event types match the SEC item codes 93% of the time. Sentiment and materiality are weak; the 89% is agreement with a second model, not accuracy.");
}

// ---------------------------------------------------------------- 10. demo divider
{
  const s = pres.addSlide({ masterName: "DARK" });
  s.addText("Live demo", { placeholder: "title" });
  s.addText([
    { text: "Dashboard: overview → search Ontrak → company timeline → top alerts → timing test", options: { breakLine: true } },
    { text: "Kafka: trades scored as they are filed; alerts when the 8-K arrives" },
  ], { x: M, y: 3.75, w: 6.6, h: 1.6, fontFace: BODY, fontSize: 20, color: C.white, margin: 0, paraSpaceAfter: 12, isTextBox: true, objectName: "demo plan" });
  fitImage(s, "runs/dashboard/4_company_timeline.png", 7.9, 0.7, W - M - 7.9, 6.1, { alt: "Dashboard company timeline page" });
  s.addNotes("About 5 minutes; follow docs/presentation_outline.md. Dashboard first (already running on the laptop), then switch to the tmux window with the Kafka replay. If either fails, use the screenshots in runs/dashboard/ and runs/phase8_kafka_demo.gif.");
}

// ---------------------------------------------------------------- 11. challenges + changes
{
  const s = content("Challenges, and what changed from the proposal", "Lessons");
  const cw = (W - 2 * M - 0.5) / 2;
  s.addText("Challenges", { x: M, y: 1.95, w: cw, h: 0.45, fontFace: HEAD, fontSize: 20, bold: true, color: C.navy, margin: 0, isTextBox: true, objectName: "challenges head" });
  bullets(s, [
    [{ text: "3 GiB memory cap per user: ", bold: true }, { text: "jobs moved to YARN; the Kafka producer rewritten" }],
    [{ text: "No prices for delisted firms: ", bold: true }, { text: "about 26% of trades, including Ontrak" }],
    [{ text: "Lot weighting: ", bold: true }, { text: "clustered placebos and issuer-weighted tests" }],
    [{ text: "HDFS small files and a 300K file quota", bold: true }],
  ], M, 2.55, cw, 4.2, 16);
  s.addShape(pres.shapes.RECTANGLE, { x: M + cw + 0.5, y: 1.95, w: cw, h: 4.8, fill: { color: C.light }, line: { color: C.light }, objectName: "changes card" });
  s.addText("Changes vs the proposal", { x: M + cw + 0.8, y: 2.15, w: cw - 0.6, h: 0.45, fontFace: HEAD, fontSize: 20, bold: true, color: C.navy, margin: 0, isTextBox: true, objectName: "changes head" });
  bullets(s, [
    [{ text: "LLM on 300 filings, not all 800k: ", bold: true }, { text: "no GPU on the cluster" }],
    [{ text: "75 Claude reference labels, ", bold: true }, { text: "not 200 hand labels (time)" }],
    [{ text: "raw/ zone used as the bronze layer", bold: true }],
    [{ text: "Parquet kept, not Iceberg: ", bold: true }, { text: "the measured gain came from file layout" }],
  ], M + cw + 0.8, 2.75, cw - 0.6, 3.9, 16);
  s.addNotes("About 45 seconds. The shared master's 3 GiB cap killed several drivers, so heavy jobs run on YARN in client mode. Missing prices for delisted companies are our biggest blind spot. Counting every lot overstated confidence about fourfold, so the key tests cluster by issuer and day. Changes: no GPU, so the LLM step ran on a 300-filing sample through an API; the reference labels came from a second model, so we report agreement, not accuracy; raw/ is the bronze layer; and Iceberg was tested but Parquet kept, because the gain came from compacting small files.");
}

// ---------------------------------------------------------------- 12. close
{
  const s = pres.addSlide({ masterName: "DARK" });
  s.addText("Questions?", { placeholder: "title" });
  s.addText([
    { text: "Insiders beat chance on timing (51.7% vs 44.2%), and blackout windows are clearly visible.", options: { breakLine: true } },
    { text: "Alerts mean 'worth review': the edge is real in aggregate, weak for any single trade.", options: { breakLine: true } },
    { text: REPO, options: { color: C.amber, hyperlink: { url: `https://${REPO}` } } },
  ], { x: M, y: 3.75, w: 12, h: 1.9, fontFace: BODY, fontSize: 20, color: C.white, margin: 0, paraSpaceAfter: 10, isTextBox: true, objectName: "takeaways" });
  s.addNotes("Q&A, about 3 minutes. Use docs/qa_crib_sheet.md. Keep answers honest: alerts are leads, not evidence; the LLM figures are agreement between two models; the Iceberg gain came from file layout.");
}

// pptxgenjs writes a second <a:pPr> (with buNone) before every run after the first in a paragraph. That is not valid
// OOXML and makes viewers drop the paragraph's bullet, so remove those mid-paragraph pPr elements.
async function fixMidParagraphPPr(file) {
  const JSZip = require("jszip");
  const zip = await JSZip.loadAsync(fs.readFileSync(file));
  let n = 0;
  for (const name of Object.keys(zip.files).filter((f) => /^ppt\/slides\/slide\d+\.xml$/.test(f))) {
    const xml = await zip.file(name).async("string");
    const fixed = xml.replace(/(<\/a:r>)<a:pPr\b[^>]*>(?:(?!<\/a:pPr>).)*<\/a:pPr>/g, (m, r) => { n++; return r; });
    zip.file(name, fixed);
  }
  fs.writeFileSync(file, await zip.generateAsync({ type: "nodebuffer", compression: "DEFLATE" }));
  return n;
}

pres.writeFile({ fileName: OUT }).then(async () => console.log(`wrote ${OUT} (removed ${await fixMidParagraphPPr(OUT)} stray pPr)`));
