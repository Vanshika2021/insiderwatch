#!/usr/bin/env bash
# Rebuild the report and slides from their sources, from the repo root:
#   NODE_MODULES=<dir containing docx and pptxgenjs> docs/build/build.sh [outdir for PDF renders]
# Needs node (with the docx and pptxgenjs packages), LibreOffice (soffice), Poppler (pdftotext, pdfinfo) and a
# python3 with Pillow (to trim the logo).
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

LOGO=""   # docs/nyu_logo.png (or .jpg) if present, trimmed of its white margin; no logo otherwise
for f in docs/nyu_logo.png docs/nyu_logo.jpg; do
  if [ -f "$f" ]; then python3 docs/build/crop_logo.py "$f" "$OUT/nyu_logo_trim.png"; LOGO="$OUT/nyu_logo_trim.png"; break; fi
done
NODE_PATH="$NODE_MODULES" LOGO="$LOGO" node docs/build/build_slides.js
zip -dq docs/final_presentation.pptx '*/' >/dev/null 2>&1 || true
render docs/final_presentation.pptx
echo "PDF renders in $OUT"
