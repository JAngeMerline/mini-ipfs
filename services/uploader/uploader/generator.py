"""Generates a Julia-set fractal PNG from a seed (same seed -> same image)."""
import io
import math
from dataclasses import asdict, dataclass

import numpy as np
from PIL import Image, ImageDraw


@dataclass
class FractalParams:
    seed: int
    width: int
    height: int
    c_real: float
    c_imag: float
    max_iter: int


def make_params(seed: int, width: int, height: int, max_iter: int = 200) -> FractalParams:
    rng = np.random.default_rng(seed)
    angle = rng.uniform(0, 2 * math.pi)
    radius = rng.uniform(0.70, 0.80)  # band around the Mandelbrot border: rich shapes
    return FractalParams(seed=seed, width=width, height=height,
                         c_real=round(radius * math.cos(angle), 6),
                         c_imag=round(radius * math.sin(angle), 6), max_iter=max_iter)


def render_julia(params: FractalParams) -> Image.Image:
    w, h = params.width, params.height
    scale = 1.6
    xs = np.linspace(-scale, scale, w)
    ys = np.linspace(-scale * h / w, scale * h / w, h)
    z = xs[None, :] + 1j * ys[:, None]
    c = complex(params.c_real, params.c_imag)

    counts = np.zeros(z.shape, dtype=np.float64)
    alive = np.ones(z.shape, dtype=bool)
    for i in range(params.max_iter):
        z[alive] = z[alive] * z[alive] + c
        escaped = alive & (np.abs(z) > 2.0)
        # smooth iteration count for soft colour bands
        counts[escaped] = i + 1 - np.log2(np.log(np.abs(z[escaped])))
        alive &= ~escaped
        if not alive.any():
            break

    t = np.clip(counts / params.max_iter, 0, 1) ** 0.5
    rng = np.random.default_rng(params.seed + 1)
    phase = rng.uniform(0, 1, 3)
    rgb = 0.5 + 0.5 * np.cos(2 * np.pi * (t[..., None] * 3.0 + phase[None, None, :]))
    rgb[alive] = 0.0  # points inside the set are black
    img = Image.fromarray((rgb * 255).astype(np.uint8), "RGB")

    draw = ImageDraw.Draw(img)
    label = f"seed={params.seed}  c={params.c_real:+.4f}{params.c_imag:+.4f}i"
    draw.rectangle([0, h - 16, 8 + 6 * len(label), h], fill=(0, 0, 0))
    draw.text((4, h - 14), label, fill=(255, 255, 255))
    return img


def generate_png(seed: int, width: int = 640, height: int = 480) -> tuple[bytes, dict]:
    params = make_params(seed, width, height)
    buf = io.BytesIO()
    render_julia(params).save(buf, format="PNG")
    return buf.getvalue(), asdict(params)
