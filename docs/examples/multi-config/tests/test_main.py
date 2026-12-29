import pytest
from sc_hook import ConfigContextError
from sc_hook.testing import use_test_config

from main import Delivery, Product, quote


def test_quote():
    with use_test_config(Product), use_test_config(Delivery):
        assert quote(2) == "tea 450"
    with use_test_config(Product, cents=300), use_test_config(Delivery, cents=0):
        assert quote(2) == "tea 600"
    with pytest.raises(ConfigContextError):
        quote(2)
