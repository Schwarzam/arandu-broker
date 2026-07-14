#!/usr/bin/env python3
"""Peewee models for the arandu broker (RAPID v01.00 alerts).

Field/attribute names match the Avro field names exactly, so the worker can
insert decoded records straight into a model with `Model.insert(record_dict)`.

Running this file creates the schema, the q3c extension, all tables and the
q3c spatial indexes:

    python models.py
"""

from peewee import (
    BigIntegerField,
    BooleanField,
    CharField,
    DateTimeField,
    DoubleField,
    FloatField,
    IntegerField,
    Model,
    SQL,
    TextField,
)

import db

ROMAN_FILTERS = ["F062", "F087", "F106", "F129", "F146", "F158", "F184", "F213"]


class BaseModel(Model):
    class Meta:
        database = db.database
        schema = db.SCHEMA
        legacy_table_names = False


class DiaObject(BaseModel):
    diaObjectId = BigIntegerField(primary_key=True)
    ra = DoubleField()
    dec = DoubleField()
    raErr = FloatField(null=True)
    decErr = FloatField(null=True)
    nDiaSources = IntegerField(null=True)
    firstDiaSourceMjdTai = DoubleField(null=True)
    lastDiaSourceMjdTai = DoubleField(null=True)
    validityStartMjdTai = DoubleField(null=True)

    class Meta:
        table_name = "dia_object"


# Per-band flux summary columns on dia_object.
for _band in ROMAN_FILTERS:
    DiaObject._meta.add_field(f"{_band}PsfFluxMean", FloatField(null=True))
    DiaObject._meta.add_field(f"{_band}PsfFluxSigma", FloatField(null=True))
    DiaObject._meta.add_field(f"{_band}PsfFluxNdata", IntegerField(null=True))
    DiaObject._meta.add_field(f"{_band}PsfFluxMin", FloatField(null=True))
    DiaObject._meta.add_field(f"{_band}PsfFluxMax", FloatField(null=True))


class DiaSource(BaseModel):
    diaSourceId = BigIntegerField(primary_key=True)
    visit = BigIntegerField(null=True)
    detector = IntegerField(null=True)
    diaObjectId = BigIntegerField(null=True, index=True)
    ssObjectId = BigIntegerField(null=True)
    parentDiaSourceId = BigIntegerField(null=True)
    midpointMjdTai = DoubleField(null=True, index=True)
    ra = DoubleField()
    dec = DoubleField()
    raErr = FloatField(null=True)
    decErr = FloatField(null=True)
    x = FloatField(null=True)
    y = FloatField(null=True)
    xErr = FloatField(null=True)
    yErr = FloatField(null=True)
    band = TextField(null=True)
    psfFlux = FloatField(null=True)
    psfFluxErr = FloatField(null=True)
    snr = FloatField(null=True)
    extendedness = FloatField(null=True)
    reliability = FloatField(null=True)
    flags = BigIntegerField(null=True)
    apFlux = FloatField(null=True)
    apFluxErr = FloatField(null=True)
    trailFlux = FloatField(null=True)
    trailFluxErr = FloatField(null=True)
    trailLength = FloatField(null=True)
    trailAngle = FloatField(null=True)
    scienceFlux = FloatField(null=True)
    scienceFluxErr = FloatField(null=True)
    templateFlux = FloatField(null=True)
    templateFluxErr = FloatField(null=True)
    dipoleMeanFlux = FloatField(null=True)
    dipoleFluxErr = FloatField(null=True)
    dipoleLength = FloatField(null=True)
    dipoleAngle = FloatField(null=True)
    ixx = FloatField(null=True)
    iyy = FloatField(null=True)
    ixy = FloatField(null=True)
    ixxErr = FloatField(null=True)
    iyyErr = FloatField(null=True)
    ixyErr = FloatField(null=True)
    pixelFlags_saturated = BooleanField(null=True)
    pixelFlags_bad = BooleanField(null=True)
    pixelFlags_edge = BooleanField(null=True)
    pixelFlags_cr = BooleanField(null=True)
    timeProcessedMjdTai = DoubleField(null=True)
    timeWithdrawnMjdTai = DoubleField(null=True)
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
    diaForcedSourceId = BigIntegerField(primary_key=True)
    diaObjectId = BigIntegerField(null=True, index=True)
    visit = BigIntegerField(null=True)
    detector = IntegerField(null=True)
    ra = DoubleField()
    dec = DoubleField()
    band = TextField(null=True)
    psfFlux = FloatField(null=True)
    psfFluxErr = FloatField(null=True)
    scienceFlux = FloatField(null=True)
    scienceFluxErr = FloatField(null=True)
    midpointMjdTai = DoubleField(null=True)
    timeProcessedMjdTai = DoubleField(null=True)
    timeWithdrawnMjdTai = DoubleField(null=True)

    class Meta:
        table_name = "dia_forced_source"


class SsSource(BaseModel):
    ssSourceId = BigIntegerField(primary_key=True)
    diaSourceId = BigIntegerField(null=True, index=True)
    ssObjectId = BigIntegerField(null=True)
    heliocentricX = DoubleField(null=True)
    heliocentricY = DoubleField(null=True)
    heliocentricZ = DoubleField(null=True)
    phaseAngle = FloatField(null=True)
    heliocentricDist = FloatField(null=True)
    topocentricDist = FloatField(null=True)

    class Meta:
        table_name = "ss_source"


class McpOrbits(BaseModel):
    id = CharField(primary_key=True)
    a = DoubleField(null=True)
    e = DoubleField(null=True)
    incl = DoubleField(null=True)
    Omega = DoubleField(null=True)
    omega = DoubleField(null=True)
    M = DoubleField(null=True)
    epoch = DoubleField(null=True)
    H = FloatField(null=True)
    G = FloatField(null=True)

    class Meta:
        table_name = "mpc_orbits"


class Alert(BaseModel):
    diaSourceId = BigIntegerField(primary_key=True)
    observation_reason = TextField(null=True)
    target_name = TextField(null=True)
    cutoutDifference = TextField(null=True)  # URL served by nginx, NULL if not saved
    cutoutScience = TextField(null=True)
    cutoutTemplate = TextField(null=True)
    ingested_at = DateTimeField(constraints=[SQL("DEFAULT now()")], index=True)

    class Meta:
        table_name = "alert"


ALL_MODELS = [DiaObject, DiaSource, DiaForcedSource, SsSource, McpOrbits, Alert]


def create_all():
    """Create schema, q3c extension, tables and q3c spatial indexes."""
    s = db.SCHEMA
    db.database.execute_sql(f"CREATE SCHEMA IF NOT EXISTS {s}")
    db.database.execute_sql("CREATE EXTENSION IF NOT EXISTS q3c")
    db.database.create_tables(ALL_MODELS)
    db.database.execute_sql(
        f'CREATE INDEX IF NOT EXISTS dia_source_q3c_idx '
        f'ON {s}.dia_source (q3c_ang2ipix("ra", "dec"))'
    )
    db.database.execute_sql(
        f'CREATE INDEX IF NOT EXISTS dia_object_q3c_idx '
        f'ON {s}.dia_object (q3c_ang2ipix("ra", "dec"))'
    )


if __name__ == "__main__":
    create_all()
    print(f"schema '{db.SCHEMA}' ready, tables: {[m._meta.table_name for m in ALL_MODELS]}")
