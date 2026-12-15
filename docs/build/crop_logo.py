"""Trim the white margin around the NYU logo for the slides: crop_logo.py <in .png/.jpg> <out .png>."""
import sys

from PIL import Image, ImageChops

src, out = sys.argv[1], sys.argv[2]
im = Image.open(src).convert("RGB")
mask = ImageChops.difference(im, Image.new("RGB", im.size, (255, 255, 255))).convert("L").point(lambda v: 255 if v > 30 else 0)
left, top, right, bottom = mask.getbbox()
pad = int(0.04 * (bottom - top))
im.crop((max(0, left - pad), max(0, top - pad), min(im.width, right + pad), min(im.height, bottom + pad))).save(out)
print(f"{out}: {right - left}x{bottom - top} logo")
