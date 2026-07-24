-- arandu broker schema: RAPID v01.00 alerts ingested from Redis.
-- Column names match the Avro field names exactly (quoted, camelCase preserved)
-- so the worker can map decoded records to columns generically.

CREATE EXTENSION IF NOT EXISTS q3c;
CREATE SCHEMA IF NOT EXISTS arandu;

-- ---------------------------------------------------------------------------
-- diaObject: astronomical object derived from DIASources
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS arandu.dia_object (
    "diaObjectId"           bigint PRIMARY KEY,
    "ra"                    double precision NOT NULL,
    "dec"                   double precision NOT NULL,
    "raErr"                 real,
    "decErr"                real,
    "nDiaSources"           integer,
    "firstDiaSourceMjdTai"  double precision,
    "lastDiaSourceMjdTai"   double precision,
    "validityStartMjdTai"   double precision,
    "F062PsfFluxMean" real, "F062PsfFluxSigma" real, "F062PsfFluxNdata" integer, "F062PsfFluxMin" real, "F062PsfFluxMax" real,
    "F087PsfFluxMean" real, "F087PsfFluxSigma" real, "F087PsfFluxNdata" integer, "F087PsfFluxMin" real, "F087PsfFluxMax" real,
    "F106PsfFluxMean" real, "F106PsfFluxSigma" real, "F106PsfFluxNdata" integer, "F106PsfFluxMin" real, "F106PsfFluxMax" real,
    "F129PsfFluxMean" real, "F129PsfFluxSigma" real, "F129PsfFluxNdata" integer, "F129PsfFluxMin" real, "F129PsfFluxMax" real,
    "F146PsfFluxMean" real, "F146PsfFluxSigma" real, "F146PsfFluxNdata" integer, "F146PsfFluxMin" real, "F146PsfFluxMax" real,
    "F158PsfFluxMean" real, "F158PsfFluxSigma" real, "F158PsfFluxNdata" integer, "F158PsfFluxMin" real, "F158PsfFluxMax" real,
    "F184PsfFluxMean" real, "F184PsfFluxSigma" real, "F184PsfFluxNdata" integer, "F184PsfFluxMin" real, "F184PsfFluxMax" real,
    "F213PsfFluxMean" real, "F213PsfFluxSigma" real, "F213PsfFluxNdata" integer, "F213PsfFluxMin" real, "F213PsfFluxMax" real
);

-- ---------------------------------------------------------------------------
-- diaSource: individual detection on a difference image
-- (also stores prvDiaSources history rows)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS arandu.dia_source (
    "diaSourceId"          bigint PRIMARY KEY,
    "visit"                bigint,
    "detector"             integer,
    "diaObjectId"          bigint,
    "ssObjectId"           bigint,
    "parentDiaSourceId"    bigint,
    "midpointMjdTai"       double precision,
    "ra"                   double precision NOT NULL,
    "dec"                  double precision NOT NULL,
    "raErr"                real,
    "decErr"               real,
    "x"                    real,
    "y"                    real,
    "xErr"                 real,
    "yErr"                 real,
    "band"                 text,
    "psfFlux"              real,
    "psfFluxErr"           real,
    "snr"                  real,
    "extendedness"         real,
    "reliability"          real,
    "flags"                bigint,
    "apFlux"               real,
    "apFluxErr"            real,
    "trailFlux"            real,
    "trailFluxErr"         real,
    "trailLength"          real,
    "trailAngle"           real,
    "scienceFlux"          real,
    "scienceFluxErr"       real,
    "templateFlux"         real,
    "templateFluxErr"      real,
    "dipoleMeanFlux"       real,
    "dipoleFluxErr"        real,
    "dipoleLength"         real,
    "dipoleAngle"          real,
    "ixx"                  real,
    "iyy"                  real,
    "ixy"                  real,
    "ixxErr"               real,
    "iyyErr"               real,
    "ixyErr"               real,
    "pixelFlags_saturated" boolean,
    "pixelFlags_bad"       boolean,
    "pixelFlags_edge"      boolean,
    "pixelFlags_cr"        boolean,
    "timeProcessedMjdTai"  double precision,
    "timeWithdrawnMjdTai"  double precision,
    "sca"                  integer,
    "field"                integer,
    "hp6"                  integer,
    "hp9"                  integer,
    "pid"                  bigint,
    "expid"                integer,
    "isdiffpos"            boolean,
    "qfit"                 real,
    "cfit"                 real,
    "redchi"               real,
    "npixfit"              integer,
    "sharpness"            real,
    "roundness1"           real,
    "roundness2"           real,
    "peak"                 real
);

-- ---------------------------------------------------------------------------
-- diaForcedSource: forced photometry at a diaObject position
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS arandu.dia_forced_source (
    "diaForcedSourceId"   bigint PRIMARY KEY,
    "diaObjectId"         bigint,
    "visit"               bigint,
    "detector"            integer,
    "ra"                  double precision NOT NULL,
    "dec"                 double precision NOT NULL,
    "band"                text,
    "psfFlux"             real,
    "psfFluxErr"          real,
    "scienceFlux"         real,
    "scienceFluxErr"      real,
    "midpointMjdTai"      double precision,
    "timeProcessedMjdTai" double precision,
    "timeWithdrawnMjdTai" double precision
);

-- ---------------------------------------------------------------------------
-- ssSource: solar system source association
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS arandu.ss_source (
    "ssSourceId"       bigint PRIMARY KEY,
    "diaSourceId"      bigint,
    "ssObjectId"       bigint,
    "heliocentricX"    double precision,
    "heliocentricY"    double precision,
    "heliocentricZ"    double precision,
    "phaseAngle"       real,
    "heliocentricDist" real,
    "topocentricDist"  real
);

-- ---------------------------------------------------------------------------
-- mpc_orbits: MPC orbital elements
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS arandu.mpc_orbits (
    "id"    text PRIMARY KEY,
    "a"     double precision,
    "e"     double precision,
    "incl"  double precision,
    "Omega" double precision,
    "omega" double precision,
    "M"     double precision,
    "epoch" double precision,
    "H"     real,
    "G"     real
);

-- ---------------------------------------------------------------------------
-- alert: top-level record + FITS cutouts
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS arandu.alert (
    "diaSourceId"       bigint PRIMARY KEY,
    "observation_reason" text,
    "target_name"       text,
    "cutoutDifference"  text,   -- URL served by nginx (file on disk), NULL if not saved
    "cutoutScience"     text,
    "cutoutTemplate"    text,
    "ingested_at"       timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Indexes
-- ---------------------------------------------------------------------------
-- q3c spatial indexes for cone / positional searches on ra/dec
CREATE INDEX IF NOT EXISTS dia_source_q3c_idx ON arandu.dia_source (q3c_ang2ipix("ra", "dec"));
CREATE INDEX IF NOT EXISTS dia_object_q3c_idx ON arandu.dia_object (q3c_ang2ipix("ra", "dec"));

-- common lookup indexes
CREATE INDEX IF NOT EXISTS dia_source_object_idx ON arandu.dia_source ("diaObjectId");
CREATE INDEX IF NOT EXISTS dia_source_mjd_idx    ON arandu.dia_source ("midpointMjdTai");
CREATE INDEX IF NOT EXISTS forced_object_idx     ON arandu.dia_forced_source ("diaObjectId");
CREATE INDEX IF NOT EXISTS ss_source_dia_idx     ON arandu.ss_source ("diaSourceId");
CREATE INDEX IF NOT EXISTS alert_ingested_idx    ON arandu.alert ("ingested_at");
