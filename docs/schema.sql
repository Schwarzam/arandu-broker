-- arandu broker schema: RAPID v01.00 alerts ingested from Redis.
-- Database columns use lowercase snake_case names.

CREATE EXTENSION IF NOT EXISTS q3c;
CREATE SCHEMA IF NOT EXISTS arandu;

CREATE TABLE IF NOT EXISTS arandu.dia_object (
    dia_object_id bigint PRIMARY KEY,
    ra double precision NOT NULL,
    dec double precision NOT NULL,
    ra_err real,
    dec_err real,
    n_dia_sources integer,
    first_dia_source_mjd_tai double precision,
    last_dia_source_mjd_tai double precision,
    validity_start_mjd_tai double precision,
    f062_psf_flux_mean real,
    f062_psf_flux_sigma real,
    f062_psf_flux_ndata integer,
    f062_psf_flux_min real,
    f062_psf_flux_max real,
    f087_psf_flux_mean real,
    f087_psf_flux_sigma real,
    f087_psf_flux_ndata integer,
    f087_psf_flux_min real,
    f087_psf_flux_max real,
    f106_psf_flux_mean real,
    f106_psf_flux_sigma real,
    f106_psf_flux_ndata integer,
    f106_psf_flux_min real,
    f106_psf_flux_max real,
    f129_psf_flux_mean real,
    f129_psf_flux_sigma real,
    f129_psf_flux_ndata integer,
    f129_psf_flux_min real,
    f129_psf_flux_max real,
    f146_psf_flux_mean real,
    f146_psf_flux_sigma real,
    f146_psf_flux_ndata integer,
    f146_psf_flux_min real,
    f146_psf_flux_max real,
    f158_psf_flux_mean real,
    f158_psf_flux_sigma real,
    f158_psf_flux_ndata integer,
    f158_psf_flux_min real,
    f158_psf_flux_max real,
    f184_psf_flux_mean real,
    f184_psf_flux_sigma real,
    f184_psf_flux_ndata integer,
    f184_psf_flux_min real,
    f184_psf_flux_max real,
    f213_psf_flux_mean real,
    f213_psf_flux_sigma real,
    f213_psf_flux_ndata integer,
    f213_psf_flux_min real,
    f213_psf_flux_max real
);

CREATE TABLE IF NOT EXISTS arandu.dia_source (
    dia_source_id bigint PRIMARY KEY,
    visit bigint,
    detector integer,
    dia_object_id bigint REFERENCES arandu.dia_object (dia_object_id) ON DELETE SET NULL,
    ss_object_id bigint,
    parent_dia_source_id bigint,
    midpoint_mjd_tai double precision,
    ra double precision NOT NULL,
    dec double precision NOT NULL,
    ra_err real,
    dec_err real,
    x real,
    y real,
    x_err real,
    y_err real,
    band text,
    psf_flux real,
    psf_flux_err real,
    snr real,
    extendedness real,
    reliability real,
    flags bigint,
    ap_flux real,
    ap_flux_err real,
    trail_flux real,
    trail_flux_err real,
    trail_length real,
    trail_angle real,
    science_flux real,
    science_flux_err real,
    template_flux real,
    template_flux_err real,
    dipole_mean_flux real,
    dipole_flux_err real,
    dipole_length real,
    dipole_angle real,
    ixx real,
    iyy real,
    ixy real,
    ixx_err real,
    iyy_err real,
    ixy_err real,
    pixel_flags_saturated boolean,
    pixel_flags_bad boolean,
    pixel_flags_edge boolean,
    pixel_flags_cr boolean,
    time_processed_mjd_tai double precision,
    time_withdrawn_mjd_tai double precision,
    sca integer,
    field integer,
    hp6 integer,
    hp9 integer,
    pid bigint,
    expid integer,
    isdiffpos boolean,
    qfit real,
    cfit real,
    redchi real,
    npixfit integer,
    sharpness real,
    roundness1 real,
    roundness2 real,
    peak real
);

CREATE TABLE IF NOT EXISTS arandu.dia_forced_source (
    dia_forced_source_id bigint PRIMARY KEY,
    dia_object_id bigint REFERENCES arandu.dia_object (dia_object_id) ON DELETE SET NULL,
    visit bigint,
    detector integer,
    ra double precision NOT NULL,
    dec double precision NOT NULL,
    band text,
    psf_flux real,
    psf_flux_err real,
    science_flux real,
    science_flux_err real,
    midpoint_mjd_tai double precision,
    time_processed_mjd_tai double precision,
    time_withdrawn_mjd_tai double precision
);

CREATE TABLE IF NOT EXISTS arandu.mpc_orbits (
    id text PRIMARY KEY,
    a double precision,
    e double precision,
    incl double precision,
    ascending_node double precision,
    argument_of_periapsis double precision,
    mean_anomaly double precision,
    epoch double precision,
    absolute_magnitude real,
    slope_parameter real
);

CREATE TABLE IF NOT EXISTS arandu.alert (
    dia_source_id bigint PRIMARY KEY REFERENCES arandu.dia_source (dia_source_id) ON DELETE CASCADE,
    target_name text,
    cutout_difference text,
    cutout_science text,
    cutout_template text,
    ingested_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS arandu.ss_source (
    ss_source_id bigint PRIMARY KEY,
    dia_source_id bigint REFERENCES arandu.alert (dia_source_id) ON DELETE CASCADE,
    ss_object_id bigint,
    heliocentric_x double precision,
    heliocentric_y double precision,
    heliocentric_z double precision,
    phase_angle real,
    heliocentric_dist real,
    topocentric_dist real
);

CREATE TABLE IF NOT EXISTS arandu.enrichment (
    enrichment_id bigserial PRIMARY KEY,
    dia_source_id bigint NOT NULL REFERENCES arandu.dia_source (dia_source_id) ON DELETE CASCADE,
    enricher_name text NOT NULL,
    version text NOT NULL,
    value jsonb,
    enriched_at timestamptz NOT NULL DEFAULT now(),
    additionals jsonb NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS dia_source_q3c_idx ON arandu.dia_source (q3c_ang2ipix(ra, dec));
CREATE INDEX IF NOT EXISTS dia_object_q3c_idx ON arandu.dia_object (q3c_ang2ipix(ra, dec));
CREATE INDEX IF NOT EXISTS dia_source_object_idx ON arandu.dia_source (dia_object_id);
CREATE INDEX IF NOT EXISTS dia_source_mjd_idx ON arandu.dia_source (midpoint_mjd_tai);
CREATE INDEX IF NOT EXISTS forced_object_idx ON arandu.dia_forced_source (dia_object_id);
CREATE INDEX IF NOT EXISTS ss_source_dia_idx ON arandu.ss_source (dia_source_id);
CREATE INDEX IF NOT EXISTS alert_ingested_idx ON arandu.alert (ingested_at);
CREATE INDEX IF NOT EXISTS enrichment_dia_source_idx ON arandu.enrichment (dia_source_id);
CREATE INDEX IF NOT EXISTS enrichment_enriched_at_idx ON arandu.enrichment (enriched_at);
CREATE INDEX IF NOT EXISTS enrichment_enricher_name_idx ON arandu.enrichment (enricher_name);
