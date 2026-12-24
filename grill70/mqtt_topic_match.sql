CREATE OR REPLACE FUNCTION mqtt_topic_match_new(filter TEXT, topic TEXT)
RETURNS BOOLEAN LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
DECLARE
  head_chars CONSTANT INT := 256;
  f TEXT[];
  t TEXT[];
  -- Levels of f and t that are known in full. Of a string that was only
  -- read in part, the last level may be cut off and is not counted.
  fn INT;
  tn INT;
  f_chars INT := head_chars;
  f_whole BOOLEAN;
  t_whole BOOLEAN;
  t_grown BOOLEAN := false;
  topic_bytes INT := octet_length(topic);
  hash INT;
  i INT := 1;
BEGIN
  IF filter IS NULL OR topic IS NULL OR filter = '' OR topic = '' THEN
    RETURN false;
  END IF;
  f_whole := octet_length(filter) <= head_chars;
  t_whole := topic_bytes <= head_chars;
  IF f_whole THEN
    IF strpos(filter, '+') = 0 THEN
      hash := strpos(filter, '#');
      IF hash = 0 THEN
        RETURN filter = topic;
      END IF;
      IF hash = 1 AND filter = '#' THEN
        RETURN topic NOT LIKE '$%';
      END IF;
      IF t_whole AND hash = length(filter) AND right(filter, 2) = '/#' THEN
        RETURN starts_with(topic, left(filter, -1)) OR topic = left(filter, -2);
      END IF;
    END IF;
    f := string_to_array(filter, '/');
    fn := array_length(f, 1);
  ELSE
    f := string_to_array(left(filter, f_chars), '/');
    fn := array_length(f, 1) - 1;
  END IF;
  -- The prefix of a filter is taken with left() and that of a topic with a
  -- cast. left() reads only the start of a stored value but all of one
  -- held in memory; the cast is the other way round. Long filters come
  -- from the subscriptions table, and the topic of a publish is in memory.
  IF t_whole THEN
    t := string_to_array(topic, '/');
    tn := array_length(t, 1);
  ELSE
    t := string_to_array(topic::varchar(256), '/');
    tn := array_length(t, 1) - 1;
  END IF;
  IF (f[1] = '#' OR f[1] = '+') AND t[1] LIKE '$%' THEN
    RETURN false;
  END IF;
  LOOP
    IF i > fn THEN
      EXIT WHEN f_whole;
      f_chars := f_chars * 4;
      f_whole := f_chars >= octet_length(filter);
      IF f_whole THEN
        f := string_to_array(filter, '/');
        fn := array_length(f, 1);
      ELSE
        f := string_to_array(left(filter, f_chars), '/');
        fn := array_length(f, 1) - 1;
      END IF;
      CONTINUE;
    END IF;
    IF f[i] = '#' THEN
      RETURN true;
    END IF;
    IF i > tn THEN
      IF t_whole THEN
        RETURN false;
      END IF;
      IF NOT t_grown AND topic_bytes > 4096 THEN
        t := string_to_array(topic::varchar(4096), '/');
        tn := array_length(t, 1) - 1;
        t_grown := true;
      ELSE
        t := string_to_array(topic, '/');
        tn := array_length(t, 1);
        t_whole := true;
      END IF;
      CONTINUE;
    END IF;
    IF f[i] <> '+' AND f[i] <> t[i] THEN
      RETURN false;
    END IF;
    i := i + 1;
  END LOOP;
  RETURN t_whole AND tn = fn;
END$$;
