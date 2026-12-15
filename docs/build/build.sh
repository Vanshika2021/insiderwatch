#!/usr/bin/env bash
# Rebuild the report and slides from their sources, from the repo root:
#   NODE_MODULES=<dir containing docx and pptxgenjs> docs/build/build.sh [outdir for PDF renders]
# Needs node (with the docx and pptxgenjs packages), LibreOffice (soffice) and Poppler (pdftotext, pdfinfo).
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${NODE_MODULES:?set NODE_MODULES to a node_modules folder with docx and pptxgenjs (npm install docx pptxgenjs)}"
OUT=${1:-$(mktemp -d)}
SOFFICE=${SOFFICE:-$(command -v soffice || echo /Applications/LibreOffice.app/Contents/MacOS/soffice)}
render() { "$SOFFICE" --headless -env:UserInstallation=file:///tmp/lo_profile_iw --convert-to pdf --outdir "$OUT" "$1" >/dev/null 2>&1; }

NODE_PATH="$NODE_MODULES" node docs/build/build_report.js
zip -d docs/final_report.docx '*/' >/dev/null 2>&1 || true
render docs/final_report.docx
python3 docs/build/fill_toc.py docs/final_report.docx "$OUT/final_report.pdf"   # table-of-contents page numbers
render docs/final_report.docx

NODE_PATH="$NODE_MODULES" node docs/build/build_slides.js
zip -dq docs/final_presentation.pptx '*/' >/dev/null 2>&1 || true
render docs/final_presentation.pptx
echo "PDF renders in $OUT"
