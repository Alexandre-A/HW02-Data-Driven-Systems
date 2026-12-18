from lakehouse.middleware.monitor import sources_in


def test_sources_in_finds_every_bronze_view_once():
    sql = "SELECT * FROM bronze_news UNION ALL BY NAME SELECT * FROM bronze_kpis k JOIN bronze_news n ON 1=1"
    assert sources_in(sql) == ["kpis", "news"]
    assert sources_in("SELECT 1") == []
