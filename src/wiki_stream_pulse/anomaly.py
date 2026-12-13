"""Detección de picos con media y varianza exponenciales (EWMA), sin guardar historia."""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(slots=True)
class Alert:
    value: float
    expected: float
    z: float


class EwmaDetector:
    """Marca un valor como anómalo si se aleja más de `threshold` desviaciones de lo esperado.

    `alpha` controla la memoria (0.1 ≈ las últimas ~20 ventanas). Durante las primeras `warmup`
    ventanas solo aprende. Un valor anómalo se incorpora con menos peso, para que un pico no
    infle la referencia y oculte el siguiente.
    """

    def __init__(self, alpha: float = 0.1, threshold: float = 3.5, warmup: int = 10) -> None:
        if not 0 < alpha < 1:
            raise ValueError("alpha debe estar entre 0 y 1")
        self.alpha = alpha
        self.threshold = threshold
        self.warmup = warmup
        self.mean: float | None = None
        self.var = 0.0
        self.n = 0

    def update(self, value: float) -> Alert | None:
        self.n += 1
        if self.mean is None:
            self.mean = value
            return None
        std = math.sqrt(self.var)
        z = (value - self.mean) / std if std > 0 else 0.0
        alert = None
        if self.n > self.warmup and abs(z) >= self.threshold:
            alert = Alert(value=value, expected=self.mean, z=z)
        a = self.alpha / 4 if alert else self.alpha
        diff = value - self.mean
        self.mean += a * diff
        self.var = (1 - a) * (self.var + a * diff * diff)
        return alert
