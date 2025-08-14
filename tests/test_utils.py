from src.utils import mean_std, zscore

def test_mean_std_basic():
    mu, s = mean_std([1,2,3])
    assert round(mu,2) == 2.00
    assert round(s,2) == 0.82

def test_zscore_zero_sigma():
    assert zscore(10, 10, 0) == 0.0