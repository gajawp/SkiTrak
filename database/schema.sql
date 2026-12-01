BEGIN;
CREATE TABLE IF NOT EXISTS swipe (
    event_id uuid PRIMARY KEY,
    skier_id integer NOT NULL CHECK (skier_id > 0),
    resort_id integer NOT NULL CHECK (resort_id BETWEEN 1 AND 10),
    season_id integer NOT NULL CHECK (season_id >= 0),
    day_id integer NOT NULL CHECK (day_id > 0),
    lift_id integer NOT NULL CHECK (lift_id BETWEEN 1 AND 40),
    vertical integer NOT NULL CHECK (vertical BETWEEN 60 AND 400),
    minute integer NOT NULL CHECK (minute BETWEEN 1 AND 360),
    occurred_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS swipe_skier_lift ON swipe (skier_id, lift_id);
CREATE INDEX IF NOT EXISTS swipe_time ON swipe USING brin (occurred_at) WITH (pages_per_range=16);

CREATE TABLE IF NOT EXISTS skier_day (
    skier_id integer NOT NULL, resort_id integer NOT NULL, season_id integer NOT NULL,
    day_id integer NOT NULL, runs bigint NOT NULL, vertical bigint NOT NULL,
    last_activity timestamptz NOT NULL,
    PRIMARY KEY (skier_id, resort_id, season_id, day_id)
);
CREATE INDEX IF NOT EXISTS resort_day_rank
    ON skier_day (resort_id, season_id, day_id, vertical DESC, skier_id);
CREATE TABLE IF NOT EXISTS swipe_second (
    bucket timestamptz PRIMARY KEY,
    runs bigint NOT NULL
);

-- A statement transition table contains only newly inserted events, even on replay.
CREATE OR REPLACE FUNCTION roll_up_swipes() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO skier_day
    SELECT skier_id, resort_id, season_id, day_id, count(*), sum(vertical), max(occurred_at)
    FROM fresh GROUP BY 1,2,3,4 ORDER BY 1,2,3,4
    ON CONFLICT (skier_id,resort_id,season_id,day_id) DO UPDATE
    SET runs = skier_day.runs + excluded.runs, vertical = skier_day.vertical + excluded.vertical,
        last_activity = greatest(skier_day.last_activity, excluded.last_activity);
    INSERT INTO swipe_second
    SELECT date_trunc('second', occurred_at), count(*) FROM fresh GROUP BY 1 ORDER BY 1
    ON CONFLICT (bucket) DO UPDATE SET runs = swipe_second.runs + excluded.runs;
    RETURN NULL;
END $$;
DROP TRIGGER IF EXISTS swipe_rollup ON swipe;
CREATE TRIGGER swipe_rollup AFTER INSERT ON swipe REFERENCING NEW TABLE AS fresh
FOR EACH STATEMENT EXECUTE FUNCTION roll_up_swipes();

CREATE OR REPLACE FUNCTION reject_reused_id() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'eventId reused with different ride fields' USING ERRCODE = '23514';
END $$;
DROP TRIGGER IF EXISTS swipe_immutable ON swipe;
CREATE TRIGGER swipe_immutable BEFORE UPDATE ON swipe FOR EACH ROW EXECUTE FUNCTION reject_reused_id();
COMMIT;
