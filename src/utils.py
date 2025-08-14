from typing import Tuple
import math

def mean_std(values):
    n = len(values)
    if n == 0:
        return 0.0, 0.0
    mu = sum(values) / n
    var = sum((x - mu) ** 2 for x in values) / n
    return mu, math.sqrt(var)

def zscore(x: float, mu: float, sigma: float) -> float:
    if sigma == 0:
        return 0.0
    return (x - mu) / sigma