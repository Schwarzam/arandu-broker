#!/usr/bin/env python3
"""Peewee models for the arandu broker (RAPID v01.00 alerts).

Database columns use lowercase snake_case names. The worker normalizes Avro
payload keys before inserting into these models.

Running this file creates the schema, the q3c extension, all tables and the
q3c spatial indexes:

    python3 -m arandu.models
"""

from peewee import (
    BigAutoField,
    BigIntegerField,
    BooleanField,
    CharField,
    DateTimeField,
    DoubleField,
    FloatField,
    ForeignKeyField,
    IntegerField,
    Model,
    SQL,
    TextField,
)
from playhouse.postgres_ext import BinaryJSONField

from arandu import db

ROMAN_FILTERS = ["F062", "F087", "F106", "F129", "F146", "F158", "F184", "F213"]


class BaseModel(Model):
    class Meta:
        database = db.database
        schema = db.SCHEMA
        legacy_table_names = False


class DiaObject(BaseModel):
    dia_object_id = BigIntegerField(primary_key=True)
    ra = DoubleField()
    dec = DoubleField()
    ra_err = FloatField(null=True)
    dec_err = FloatField(null=True)
    n_dia_sources = IntegerField(null=True)
    first_dia_source_mjd_tai = DoubleField(null=True)
    last_dia_source_mjd_tai = DoubleField(null=True)
    validity_start_mjd_tai = DoubleField(null=True)

    class Meta:
        table_name = "dia_object"


for _band in ROMAN_FILTERS:
    _prefix = _band.lower()
    DiaObject._meta.add_field(f"{_prefix}_psf_flux_mean", FloatField(null=True))
    DiaObject._meta.add_field(f"{_prefix}_psf_flux_sigma", FloatField(null=True))
    DiaObject._meta.add_field(f"{_prefix}_psf_flux_ndata", IntegerField(null=True))
    DiaObject._meta.add_field(f"{_prefix}_psf_flux_min", FloatField(null=True))
    DiaObject._meta.add_field(f"{_prefix}_psf_flux_max", FloatField(null=True))


class DiaSource(BaseModel):
    dia_source_id = BigIntegerField(primary_key=True)
    visit = BigIntegerField(null=True)
    detector = IntegerField(null=True)
    dia_object = ForeignKeyField(
        DiaObject,
        field=DiaObject.dia_object_id,
        column_name="dia_object_id",
        null=True,
        backref="dia_sources",
        on_delete="SET NULL",
        index=True,
    )
    ss_object_id = BigIntegerField(null=True)
    parent_dia_source_id = BigIntegerField(null=True)
    midpoint_mjd_tai = DoubleField(null=True, index=True)
    ra = DoubleField()
    dec = DoubleField()
    ra_err = FloatField(null=True)
    dec_err = FloatField(null=True)
    x = FloatField(null=True)
    y = FloatField(null=True)
    x_err = FloatField(null=True)
    y_err = FloatField(null=True)
    band = TextField(null=True)
    psf_flux = FloatField(null=True)
    psf_flux_err = FloatField(null=True)
    snr = FloatField(null=True)
    extendedness = FloatField(null=True)
    reliability = FloatField(null=True)
    flags = BigIntegerField(null=True)
    ap_flux = FloatField(null=True)
    ap_flux_err = FloatField(null=True)
    trail_flux = FloatField(null=True)
    trail_flux_err = FloatField(null=True)
    trail_length = FloatField(null=True)
    trail_angle = FloatField(null=True)
    science_flux = FloatField(null=True)
    science_flux_err = FloatField(null=True)
    template_flux = FloatField(null=True)
    template_flux_err = FloatField(null=True)
    dipole_mean_flux = FloatField(null=True)
    dipole_flux_err = FloatField(null=True)
    dipole_length = FloatField(null=True)
    dipole_angle = FloatField(null=True)
    ixx = FloatField(null=True)
    iyy = FloatField(null=True)
    ixy = FloatField(null=True)
    ixx_err = FloatField(null=True)
    iyy_err = FloatField(null=True)
    ixy_err = FloatField(null=True)
    pixel_flags_saturated = BooleanField(null=True)
    pixel_flags_bad = BooleanField(null=True)
    pixel_flags_edge = BooleanField(null=True)
    pixel_flags_cr = BooleanField(null=True)
    time_processed_mjd_tai = DoubleField(null=True)
    time_withdrawn_mjd_tai = DoubleField(null=True)
    sca = IntegerField(null=True)
    field = IntegerField(null=True)
    hp6 = IntegerField(null=True)
    hp9 = IntegerField(null=True)
    pid = BigIntegerField(null=True)
    expid = IntegerField(null=True)
    isdiffpos = BooleanField(null=True)
    qfit = FloatField(null=True)
    cfit = FloatField(null=True)
    redchi = FloatField(null=True)
    npixfit = IntegerField(null=True)
    sharpness = FloatField(null=True)
    roundness1 = FloatField(null=True)
    roundness2 = FloatField(null=True)
    peak = FloatField(null=True)

    class Meta:
        table_name = "dia_source"


class DiaForcedSource(BaseModel):
    dia_forced_source_id = BigIntegerField(primary_key=True)
    dia_object = ForeignKeyField(
        DiaObject,
        field=DiaObject.dia_object_id,
        column_name="dia_object_id",
        null=True,
        backref="dia_forced_sources",
        on_delete="SET NULL",
        index=True,
    )
    visit = BigIntegerField(null=True)
    detector = IntegerField(null=True)
    ra = DoubleField()
    dec = DoubleField()
    band = TextField(null=True)
    psf_flux = FloatField(null=True)
    psf_flux_err = FloatField(null=True)
    science_flux = FloatField(null=True)
    science_flux_err = FloatField(null=True)
    midpoint_mjd_tai = DoubleField(null=True)
    time_processed_mjd_tai = DoubleField(null=True)
    time_withdrawn_mjd_tai = DoubleField(null=True)

    class Meta:
        table_name = "dia_forced_source"


class McpOrbits(BaseModel):
    id = CharField(primary_key=True)
    a = DoubleField(null=True)
    e = DoubleField(null=True)
    incl = DoubleField(null=True)
    ascending_node = DoubleField(null=True)
    argument_of_periapsis = DoubleField(null=True)
    mean_anomaly = DoubleField(null=True)
    epoch = DoubleField(null=True)
    absolute_magnitude = FloatField(null=True)
    slope_parameter = FloatField(null=True)

    class Meta:
        table_name = "mpc_orbits"


class Alert(BaseModel):
    dia_source = ForeignKeyField(
        DiaSource,
        field=DiaSource.dia_source_id,
        column_name="dia_source_id",
        primary_key=True,
        backref="alert",
        on_delete="CASCADE",
    )
    target_name = TextField(null=True)
    cutout_difference = TextField(null=True)
    cutout_science = TextField(null=True)
    cutout_template = TextField(null=True)
    ingested_at = DateTimeField(constraints=[SQL("DEFAULT now()")], index=True)

    class Meta:
        table_name = "alert"


class SsSource(BaseModel):
    ss_source_id = BigIntegerField(primary_key=True)
    dia_source = ForeignKeyField(
        Alert,
        field=Alert.dia_source,
        column_name="dia_source_id",
        null=True,
        backref="ss_sources",
        on_delete="CASCADE",
        index=True,
    )
    ss_object_id = BigIntegerField(null=True)
    heliocentric_x = DoubleField(null=True)
    heliocentric_y = DoubleField(null=True)
    heliocentric_z = DoubleField(null=True)
    phase_angle = FloatField(null=True)
    heliocentric_dist = FloatField(null=True)
    topocentric_dist = FloatField(null=True)

    class Meta:
        table_name = "ss_source"


class Enrichment(BaseModel):
    """A versioned prediction emitted by an enricher for a DIA source."""

    enrichment_id = BigAutoField()
    dia_source = ForeignKeyField(
        DiaSource,
        field=DiaSource.dia_source_id,
        column_name="dia_source_id",
        backref="enrichments",
        on_delete="CASCADE",
        index=True,
    )
    enricher_name = TextField(index=True)
    version = TextField()
    # Late-result workers populate this deterministic key. Legacy append-only
    # rows remain NULL and therefore remain valid historical records.
    result_key = TextField(null=True, unique=True)
    value = BinaryJSONField(null=True)
    enriched_at = DateTimeField(constraints=[SQL("DEFAULT now()")], index=True)
    additionals = BinaryJSONField(default=dict)

    class Meta:
        table_name = "enrichment"


ALL_MODELS = [DiaObject, DiaSource, DiaForcedSource, McpOrbits, Alert, SsSource, Enrichment]


def create_all():
    """Create schema, q3c extension, tables and q3c spatial indexes."""
    schema = db.SCHEMA
    db.database.execute_sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    db.database.execute_sql("CREATE EXTENSION IF NOT EXISTS q3c")
    db.database.create_tables(ALL_MODELS)
    db.database.execute_sql(
        f'CREATE INDEX IF NOT EXISTS dia_source_q3c_idx '
        f"ON {schema}.dia_source (q3c_ang2ipix(ra, dec))"
    )
    db.database.execute_sql(
        f'CREATE INDEX IF NOT EXISTS dia_object_q3c_idx '
        f"ON {schema}.dia_object (q3c_ang2ipix(ra, dec))"
    )


if __name__ == "__main__":
    create_all()
    print(f"schema '{db.SCHEMA}' ready, tables: {[m._meta.table_name for m in ALL_MODELS]}")
