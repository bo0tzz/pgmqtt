SELECT msg_id FROM mqtt_publish_old('site/7/dev/3/state', '\x6162636465666768'::bytea, 1::smallint, false, NULL, 'bench', 10000);
