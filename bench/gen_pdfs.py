"""Benchmark PDFs: N-page letter-size PDFs, a line of text per page (the mock's content is keyed, not read).
CLI: python -m bench.gen_pdfs <count> <pages> <out_dir>"""
import io
import sys
from pathlib import Path

import pikepdf


def pdf_bytes(pages: int) -> bytes:
    pdf = pikepdf.new()
    font = pdf.make_indirect(pikepdf.Dictionary(Type=pikepdf.Name.Font, Subtype=pikepdf.Name.Type1,
                                                BaseFont=pikepdf.Name.Helvetica))
    for i in range(pages):
        pdf.add_blank_page(page_size=(612, 792))
        page = pdf.pages[-1]
        page.Resources = pikepdf.Dictionary(Font=pikepdf.Dictionary(F1=font))
        page.Contents = pdf.make_stream(f"BT /F1 24 Tf 72 700 Td (Benchmark page {i + 1}) Tj ET".encode())
    buf = io.BytesIO()
    pdf.save(buf)
    return buf.getvalue()


if __name__ == "__main__":
    n, p, out = int(sys.argv[1]), int(sys.argv[2]), Path(sys.argv[3])
    out.mkdir(parents=True, exist_ok=True)
    body = pdf_bytes(p)
    for i in range(n):
        (out / f"bench-{i + 1:03d}.pdf").write_bytes(body)
    print(f"wrote {n} x {p}-page PDFs ({len(body)} bytes each) to {out}")
