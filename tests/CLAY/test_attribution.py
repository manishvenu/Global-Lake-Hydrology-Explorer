from GLHE.CLAY import attribution


def test_attribution_text_has_credit_lines():
    text = attribution.attribution_text()
    assert "Copernicus Climate Change Service" in text
    assert "10.24381/cds.68d2bb30" in text
    assert "CARTO" in text
    assert "OpenStreetMap" in attribution.PAGE_LINE
