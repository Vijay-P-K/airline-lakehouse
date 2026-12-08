"""Declarative definition of the batch (reference) sources the lakehouse ingests.

Each entry drives both directions: bronze_batch reads landing/{name}/ with .format/.schema,
silver_batch cleans, DQ-checks and upserts the natural key into silver.{name}.
"""
from dataclasses import dataclass, field


@dataclass(frozen=True)
class SourceConfig:
    name: str
    format: str
    schema: str                 # bronze schema, all STRING (silver casts)
    keys: list[str] = field(default_factory=list)       # natural key in silver
    order_by: list[str] = field(default_factory=list)   # latest-wins ordering, descending


SOURCES = {
    'customers': SourceConfig(
        name='customers', format='json',
        schema=('customer_id string, first_name string, last_name string, email string, phone string, '
                'date_of_birth string, country_code string, loyalty_tier string, loyalty_points string, '
                'signup_date string, updated_at string, is_deleted string'),
        keys=['customer_id'], order_by=['updated_at', '_batch_date']),
    'airports': SourceConfig(
        name='airports', format='csv',
        schema=('airport_code string, icao_code string, name string, city string, country_code string, '
                'latitude string, longitude string, timezone string, elevation_ft string'),
        keys=['airport_code'], order_by=['_batch_date']),
    'aircraft_fleet': SourceConfig(
        name='aircraft_fleet', format='json',
        schema=('tail_number string, aircraft_type string, manufacturer string, seats_economy string, '
                'seats_premium string, seats_business string, delivery_date string, status string'),
        keys=['tail_number'], order_by=['_batch_date']),
    'fx_rates': SourceConfig(
        name='fx_rates', format='json',
        schema='rate_date string, currency string, inr_per_unit string',
        keys=['rate_date', 'currency'], order_by=['_batch_date']),
}
