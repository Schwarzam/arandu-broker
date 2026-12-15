#!/usr/bin/env python3
"""Peewee models for the native Roman RAPID v00.10 alert schema."""

from peewee import (
    BigAutoField, BigIntegerField, BlobField, BooleanField, CharField,
    DateTimeField, DoubleField, FloatField, ForeignKeyField, IntegerField,
    Model, SQL, TextField,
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
    ra0 = DoubleField()
    dec0 = DoubleField()
    ra = DoubleField()
    dec = DoubleField()
    ra_sigma = FloatField(null=True)
    dec_sigma = FloatField(null=True)
    n_dia_sources = IntegerField(null=True)
    n_coverage = IntegerField(null=True)
    first_dia_source_mjd = DoubleField(null=True, index=True)
    last_dia_source_mjd = DoubleField(null=True, index=True)
    photo_z = FloatField(null=True)
    photo_z_err = FloatField(null=True)

    class Meta:
        table_name = "dia_object"


for _band in ROMAN_FILTERS:
    _prefix = _band.lower()
    for _suffix, _field in (
        ("psf_flux_mean", FloatField(null=True)),
        ("psf_flux_mean_err", FloatField(null=True)),
        ("psf_flux_sigma", FloatField(null=True)),
        ("psf_flux_ndata", IntegerField(null=True)),
        ("psf_flux_min", FloatField(null=True)),
        ("psf_flux_max", FloatField(null=True)),
        ("psf_flux_max_slope", FloatField(null=True)),
        ("psf_flux_err_mean", FloatField(null=True)),
    ):
        DiaObject._meta.add_field(f"{_prefix}_{_suffix}", _field)


class DiaSource(BaseModel):
    dia_source_id = BigIntegerField(primary_key=True)
    exp_id = BigIntegerField(null=True)
    detector = IntegerField(null=True)
    dia_object = ForeignKeyField(
        DiaObject, field=DiaObject.dia_object_id, column_name="dia_object_id",
        null=True, backref="dia_sources", on_delete="SET NULL", index=True,
    )
    midpoint_mjd = DoubleField(null=True, index=True)
    time_processed_mjd = DoubleField(null=True)
    exposure_time = FloatField(null=True)
    ra = DoubleField()
    dec = DoubleField()
    x = FloatField(null=True)
    y = FloatField(null=True)
    x_err = FloatField(null=True)
    y_err = FloatField(null=True)
    ra_err = FloatField(null=True)
    dec_err = FloatField(null=True)
    band = TextField(null=True)
    psf_flux = FloatField(null=True)
    psf_flux_err = FloatField(null=True)
    snr = FloatField(null=True)
    is_negative = BooleanField(null=True)
    ap_flux = FloatField(null=True)
    ap_flux_err = FloatField(null=True)
    zero_point = FloatField(null=True)
    pixel_area_factor = FloatField(null=True)
    science_flux = FloatField(null=True)
    science_flux_err = FloatField(null=True)
    ref_flux = FloatField(null=True)
    ref_flux_err = FloatField(null=True)
    diffimglimmag = FloatField(null=True)
    psf_qfit = FloatField(null=True)
    psf_cfit = FloatField(null=True)
    psf_r_chi2 = FloatField(null=True)
    psf_ndata = IntegerField(null=True)
    sharpness = FloatField(null=True)
    roundness1 = FloatField(null=True)
    roundness2 = FloatField(null=True)
    elongation = FloatField(null=True)
    peak = FloatField(null=True)
    extendedness = FloatField(null=True)
    reliability = FloatField(null=True)
    reliability_threshold = FloatField(null=True)
    reliability_version = TextField(null=True)
    ixx = FloatField(null=True)
    iyy = FloatField(null=True)
    ixy = FloatField(null=True)
    ixx_err = FloatField(null=True)
    iyy_err = FloatField(null=True)
    ixy_err = FloatField(null=True)
    psf_fit_flags = BigIntegerField(null=True)
    is_ss_candidate = BooleanField(null=True)
    first_ref_mjd = DoubleField(null=True)
    last_ref_mjd = DoubleField(null=True)
    ref_may_contain_object = BooleanField(null=True)
    field = IntegerField(null=True)
    hp6 = IntegerField(null=True)
    hp9 = IntegerField(null=True)
    diff_image_id = BigIntegerField(null=True)
    observation_id = TextField(null=True)
    program = IntegerField(null=True)
    plan = IntegerField(null=True)
    pass_ = IntegerField(null=True, column_name="pass")
    segment = IntegerField(null=True)
    observation = IntegerField(null=True)
    visit = IntegerField(null=True)
    exposure = IntegerField(null=True)
    survey = TextField(null=True)
    program_category = TextField(null=True)

    class Meta:
        table_name = "dia_source"


class DiaForcedSource(BaseModel):
    dia_forced_source_id = BigIntegerField(primary_key=True)
    dia_object = ForeignKeyField(
        DiaObject, field=DiaObject.dia_object_id, column_name="dia_object_id",
        null=True, backref="dia_forced_sources", on_delete="SET NULL", index=True,
    )
    exp_id = BigIntegerField(null=True)
    detector = IntegerField(null=True)
    ra = DoubleField()
    dec = DoubleField()
    band = TextField(null=True)
    psf_flux = FloatField(null=True)
    psf_flux_err = FloatField(null=True)
    science_flux = FloatField(null=True)
    science_flux_err = FloatField(null=True)
    zero_point = FloatField(null=True)
    pixel_area_factor = FloatField(null=True)
    psf_fit_flags = BigIntegerField(null=True)
    midpoint_mjd = DoubleField(null=True, index=True)
    time_processed_mjd = DoubleField(null=True)

    class Meta:
        table_name = "dia_forced_source"


class Alert(BaseModel):
    dia_source = ForeignKeyField(
        DiaSource, field=DiaSource.dia_source_id, column_name="dia_source_id",
        primary_key=True, backref="alert", on_delete="CASCADE",
    )
    cutout_difference = TextField(null=True)
    cutout_science = TextField(null=True)
    cutout_reference = TextField(null=True)
    ss_matches = BinaryJSONField(null=True)
    ref_star_matches = BinaryJSONField(null=True)
    ref_galaxy_matches = BinaryJSONField(null=True)
    ned_matches = BinaryJSONField(null=True)
    lvs_matches = BinaryJSONField(null=True)
    gaia_matches = BinaryJSONField(null=True)
    ingested_at = DateTimeField(constraints=[SQL("DEFAULT now()")], index=True)

    class Meta:
        table_name = "alert"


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


class SsSource(BaseModel):
    ss_source_id = BigIntegerField(primary_key=True)
    dia_source = ForeignKeyField(
        Alert, field=Alert.dia_source, column_name="dia_source_id", null=True,
        backref="ss_sources", on_delete="CASCADE", index=True,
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


class RallyAlert(BaseModel):
    dia_source = ForeignKeyField(
        DiaSource, field=DiaSource.dia_source_id, column_name="dia_source_id",
        primary_key=True, backref="rally_packet", on_delete="CASCADE",
    )
    dataset = TextField()
    source_file = TextField()
    record_index = IntegerField()
    schema_name = TextField()
    event_mjd = DoubleField(null=True)
    payload = BlobField()
    alert_json = BinaryJSONField()
    ingested_at = DateTimeField(constraints=[SQL("DEFAULT now()")], index=True)

    class Meta:
        table_name = "rally_alert"


class Enrichment(BaseModel):
    enrichment_id = BigAutoField()
    dia_source = ForeignKeyField(
        DiaSource, field=DiaSource.dia_source_id, column_name="dia_source_id",
        backref="enrichments", on_delete="CASCADE", index=True,
    )
    enricher_name = TextField(index=True)
    version = TextField()
    result_key = TextField(null=True, unique=True)
    value = BinaryJSONField(null=True)
    enriched_at = DateTimeField(constraints=[SQL("DEFAULT now()")], index=True)
    additionals = BinaryJSONField(default=dict)

    class Meta:
        table_name = "enrichment"


ALL_MODELS = [
    DiaObject, DiaSource, DiaForcedSource, Alert, McpOrbits, SsSource,
    RallyAlert, Enrichment,
]


def create_all():
    schema = db.SCHEMA
    db.database.execute_sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    db.database.execute_sql("CREATE EXTENSION IF NOT EXISTS q3c")
    db.database.create_tables(ALL_MODELS)
    db.database.execute_sql(
        f"CREATE INDEX IF NOT EXISTS dia_source_q3c_idx ON {schema}.dia_source (q3c_ang2ipix(ra, dec))"
    )
    db.database.execute_sql(
        f"CREATE INDEX IF NOT EXISTS dia_object_q3c_idx ON {schema}.dia_object (q3c_ang2ipix(ra, dec))"
    )


if __name__ == "__main__":
    create_all()
    print(f"schema '{db.SCHEMA}' ready: {[model._meta.table_name for model in ALL_MODELS]}")
