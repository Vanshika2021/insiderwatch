"""Fill in the page numbers of the table of contents in docs/final_report.docx.

docx-js writes the TOC entries with empty PAGEREF fields, so viewers that don't recalculate fields (LibreOffice,
Google Docs, Preview) show no page numbers. This reads the rendered PDF (pdftotext, from Poppler), finds the page
each heading starts on, and writes that number into the field's cached result. The field itself is kept, so Word
can still update it.

  python3 docs/build/fill_toc.py docs/final_report.docx rendered.pdf
"""
import re
import subprocess
import sys
import zipfile
from xml.sax.saxutils import unescape


def page_texts(pdf):
    n = int(re.search(r"Pages:\s+(\d+)", subprocess.run(["pdfinfo", pdf], capture_output=True, text=True).stdout).group(1))
    return [subprocess.run(["pdftotext", "-layout", "-f", str(p), "-l", str(p), pdf, "-"],
                           capture_output=True, text=True).stdout for p in range(1, n + 1)]


def main(docx, pdf):
    with zipfile.ZipFile(docx) as z:
        items = [(i, z.read(i.filename)) for i in z.infolist()]
    xml = dict((i.filename, b) for i, b in items)["word/document.xml"].decode("utf-8")
    entries = re.findall(r'<w:hyperlink w:history="1" w:anchor="(_Toc\d+)"><w:r><w:t xml:space="preserve">(.*?)</w:t>', xml)
    pages = page_texts(pdf)
    toc_page = next(i for i, t in enumerate(pages) if "Table of contents" in t)
    found, start = {}, toc_page + 1
    for anchor, text in entries:
        title = unescape(text, {"&quot;": '"', "&apos;": "'"})
        for p in range(start, len(pages)):
            if any(line.strip() == title for line in pages[p].splitlines()):
                found[anchor] = p + 1          # 1-based page number
                start = p
                break
        else:
            raise SystemExit(f"heading not found in the PDF: {title!r}")
    for anchor, page in found.items():
        pat = (f'(<w:instrText xml:space="preserve">PAGEREF {anchor} \\\\h</w:instrText><w:fldChar w:fldCharType="separate"/>)'
               '(?:</w:r><w:r><w:t>\\d+</w:t></w:r><w:r>)?(<w:fldChar w:fldCharType="end"/>)')
        xml, n = re.subn(pat, lambda m: f'{m.group(1)}</w:r><w:r><w:t>{page}</w:t></w:r><w:r>{m.group(2)}', xml)
        if n != 1:
            raise SystemExit(f"PAGEREF for {anchor} matched {n} times")
    with zipfile.ZipFile(docx, "w", zipfile.ZIP_DEFLATED) as z:
        for info, data in items:
            z.writestr(info, xml.encode("utf-8") if info.filename == "word/document.xml" else data)
    for (anchor, text) in entries:
        print(f"{found[anchor]:>3}  {unescape(text)}")


if __name__ == "__main__":
    main(*sys.argv[1:3])
