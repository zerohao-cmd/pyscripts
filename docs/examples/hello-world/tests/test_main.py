from main import add


def test_add():
    assert add(1, 2) == 3
    assert add(a=-3, b=3) == 0
