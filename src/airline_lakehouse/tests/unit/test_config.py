"""Table naming per environment: UC catalog (free) vs local two-part names."""
from airline_lakehouse.config import load_settings


def test_free_env_tables_are_three_part():
    assert load_settings('free').table('gold', 'x') == 'workspace.gold.x'


def test_local_env_tables_are_two_part():
    assert load_settings('local').table('gold', 'x') == 'gold.x'
