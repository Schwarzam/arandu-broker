-- Native Roman RAPID v00.10 database schema.
-- Times are UTC-scale MJD, matching the Rally packet definitions.

CREATE EXTENSION IF NOT EXISTS q3c;
CREATE SCHEMA IF NOT EXISTS arandu;

CREATE TABLE IF NOT EXISTS arandu.dia_object (
    dia_object_id bigint PRIMARY KEY,
    ra0 double precision NOT NULL,
    dec0 double precision NOT NULL,
    ra double precision NOT NULL,
    dec double precision NOT NULL,
    ra_sigma real,
    dec_sigma real,
    n_dia_sources integer,
    n_coverage integer,
    first_dia_source_mjd double precision,
    last_dia_source_mjd double precision,
    photo_z real,
    photo_z_err real
);

CREATE TABLE IF NOT EXISTS arandu.dia_source (
    dia_source_id bigint PRIMARY KEY,
    exp_id bigint,
    detector integer,
    dia_object_id bigint REFERENCES arandu.dia_object(dia_object_id) ON DELETE SET NULL,
    midpoint_mjd double precision,
    time_processed_mjd double precision,
    exposure_time real,
    ra double precision NOT NULL,
    dec double precision NOT NULL,
    x real, y real, x_err real, y_err real, ra_err real, dec_err real,
    band text, psf_flux real, psf_flux_err real, snr real, is_negative boolean,
    ap_flux real, ap_flux_err real, zero_point real, pixel_area_factor real,
    science_flux real, science_flux_err real, ref_flux real, ref_flux_err real,
    diffimglimmag real, psf_qfit real, psf_cfit real, psf_r_chi2 real,
    psf_ndata integer, sharpness real, roundness1 real, roundness2 real,
    elongation real, peak real, extendedness real, reliability real,
    reliability_threshold real, reliability_version text,
    ixx real, iyy real, ixy real, ixx_err real, iyy_err real, ixy_err real,
    psf_fit_flags bigint, is_ss_candidate boolean,
    first_ref_mjd double precision, last_ref_mjd double precision,
    ref_may_contain_object boolean, field integer, hp6 integer, hp9 integer,
    diff_image_id bigint, observation_id text, program integer, plan integer,
    "pass" integer, segment integer, observation integer, visit integer,
    exposure integer, survey text, program_category text
);

CREATE TABLE IF NOT EXISTS arandu.dia_forced_source (
    dia_forced_source_id bigint PRIMARY KEY,
    dia_object_id bigint REFERENCES arandu.dia_object(dia_object_id) ON DELETE SET NULL,
    exp_id bigint, detector integer, ra double precision NOT NULL,
    dec double precision NOT NULL, band text, psf_flux real, psf_flux_err real,
    science_flux real, science_flux_err real, zero_point real,
    pixel_area_factor real, psf_fit_flags bigint,
    midpoint_mjd double precision, time_processed_mjd double precision
);

CREATE TABLE IF NOT EXISTS arandu.alert (
    dia_source_id bigint PRIMARY KEY REFERENCES arandu.dia_source(dia_source_id) ON DELETE CASCADE,
    cutout_difference text,
    cutout_science text,
    cutout_reference text,
    ss_matches jsonb,
    ref_star_matches jsonb,
    ref_galaxy_matches jsonb,
    ned_matches jsonb,
    lvs_matches jsonb,
    gaia_matches jsonb,
    ingested_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS arandu.mpc_orbits (
    id text PRIMARY KEY, a double precision, e double precision, incl double precision,
    ascending_node double precision, argument_of_periapsis double precision,
    mean_anomaly double precision, epoch double precision,
    absolute_magnitude real, slope_parameter real
);

CREATE TABLE IF NOT EXISTS arandu.ss_source (
    ss_source_id bigint PRIMARY KEY,
    dia_source_id bigint REFERENCES arandu.alert(dia_source_id) ON DELETE CASCADE,
    ss_object_id bigint, heliocentric_x double precision, heliocentric_y double precision,
    heliocentric_z double precision, phase_angle real, heliocentric_dist real,
    topocentric_dist real
);

CREATE TABLE IF NOT EXISTS arandu.rally_alert (
    dia_source_id bigint PRIMARY KEY REFERENCES arandu.dia_source(dia_source_id) ON DELETE CASCADE,
    dataset text NOT NULL, source_file text NOT NULL, record_index integer NOT NULL,
    schema_name text NOT NULL, event_mjd double precision, payload bytea NOT NULL,
    alert_json jsonb NOT NULL, ingested_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS arandu.enrichment (
    enrichment_id bigserial PRIMARY KEY,
    dia_source_id bigint NOT NULL REFERENCES arandu.dia_source(dia_source_id) ON DELETE CASCADE,
    enricher_name text NOT NULL, version text NOT NULL, result_key text UNIQUE,
    value jsonb, enriched_at timestamptz NOT NULL DEFAULT now(),
    additionals jsonb NOT NULL DEFAULT '{}'::jsonb
);

DO $$
DECLARE band text;
BEGIN
  FOREACH band IN ARRAY ARRAY['f062','f087','f106','f129','f146','f158','f184','f213'] LOOP
    EXECUTE format('ALTER TABLE arandu.dia_object ADD COLUMN IF NOT EXISTS %I real', band || '_psf_flux_mean');
    EXECUTE format('ALTER TABLE arandu.dia_object ADD COLUMN IF NOT EXISTS %I real', band || '_psf_flux_mean_err');
    EXECUTE format('ALTER TABLE arandu.dia_object ADD COLUMN IF NOT EXISTS %I real', band || '_psf_flux_sigma');
    EXECUTE format('ALTER TABLE arandu.dia_object ADD COLUMN IF NOT EXISTS %I integer', band || '_psf_flux_ndata');
    EXECUTE format('ALTER TABLE arandu.dia_object ADD COLUMN IF NOT EXISTS %I real', band || '_psf_flux_min');
    EXECUTE format('ALTER TABLE arandu.dia_object ADD COLUMN IF NOT EXISTS %I real', band || '_psf_flux_max');
    EXECUTE format('ALTER TABLE arandu.dia_object ADD COLUMN IF NOT EXISTS %I real', band || '_psf_flux_max_slope');
    EXECUTE format('ALTER TABLE arandu.dia_object ADD COLUMN IF NOT EXISTS %I real', band || '_psf_flux_err_mean');
  END LOOP;
END $$;

CREATE INDEX IF NOT EXISTS dia_source_q3c_idx ON arandu.dia_source(q3c_ang2ipix(ra, dec));
CREATE INDEX IF NOT EXISTS dia_object_q3c_idx ON arandu.dia_object(q3c_ang2ipix(ra, dec));
CREATE INDEX IF NOT EXISTS dia_source_mjd_idx ON arandu.dia_source(midpoint_mjd);
CREATE INDEX IF NOT EXISTS alert_ingested_idx ON arandu.alert(ingested_at);
