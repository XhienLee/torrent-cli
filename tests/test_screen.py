from btc import screen


def test_clean_shows_control_codes_instead_of_running_them():
    name = "evil\x1b]0;PWNED\x07\x1b[2Jname\u202egnp.exe"
    cleaned = screen.clean(name)
    assert "\x1b" not in cleaned and "\x07" not in cleaned and "\u202e" not in cleaned
    assert cleaned == r"evil\x1b]0;PWNED\x07\x1b[2Jname\u202egnp.exe"


def test_clean_keeps_ordinary_names():
    assert screen.clean("Ubuntu 24.04 [ñ 日本].iso") == "Ubuntu 24.04 [ñ 日本].iso"
    assert screen.clean("line one\nline two") == r"line one\nline two"
    assert screen.clean("line one\nline two", newlines=True) == "line one\nline two"
