INSERT INTO swipe (event_id,skier_id,resort_id,season_id,day_id,lift_id,vertical,minute,occurred_at)
SELECT event_id,skier_id,resort_id,season_id,day_id,lift_id,vertical,minute,occurred_at
FROM jsonb_to_recordset(%s::jsonb) AS ride(event_id uuid, skier_id int, resort_id int,
    season_id int, day_id int, lift_id int, vertical int, minute int, occurred_at timestamptz)
ORDER BY event_id
ON CONFLICT (event_id) DO UPDATE SET event_id = excluded.event_id
WHERE (swipe.skier_id,swipe.resort_id,swipe.day_id,swipe.lift_id,swipe.vertical,swipe.minute)
    IS DISTINCT FROM
      (excluded.skier_id,excluded.resort_id,excluded.day_id,excluded.lift_id,excluded.vertical,excluded.minute)
   OR (swipe.season_id <> 0 AND excluded.season_id <> 0 AND swipe.season_id <> excluded.season_id)
