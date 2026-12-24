-- Compares mqtt_topic_match_new (and a copy with a 3-character head, which
-- forces the read-more paths) with the function of migration 0001.
-- Every *_diff column must be 0. See README.md.
\set ON_ERROR_STOP on
\echo == random valid filters and topics
select setseed(0.70);
create temp table ft as
with lv(l) as (values ('a'),('b'),(''),('$x'),('é'),('ab')),
topics as (
  select g, (select string_agg((array['a','b','','$x','é','ab','a','a'])[1+floor(random()*8)::int + 0*g*i], '/' order by i)
               from generate_series(1, 1+floor(random()*12)::int + 0*g) i) t
    from generate_series(1,400000) g),
filters as (
  select g, (select string_agg((array['a','b','','$x','é','ab','a','+','+','a'])[1+floor(random()*10)::int + 0*g*i], '/' order by i)
               from generate_series(1, 1+floor(random()*12)::int + 0*g) i) f,
         random() r
    from generate_series(1,400000) g)
select case when r < 0.25 then case when f = '' then '#' else f || '/#' end
            when r < 0.30 then '#' else f end as f, t
  from topics join filters using (g);
delete from ft where f = '' or t = '';
select count(*) total, count(*) filter (where mqtt_topic_match(f,t)) matches,
       count(*) filter (where mqtt_topic_match(f,t) is distinct from mqtt_topic_match_new(f,t)) new_diff,
       count(*) filter (where mqtt_topic_match(f,t) is distinct from mqtt_topic_match_new_small(f,t)) small_diff
  from ft;
drop table ft;
\echo == filters derived from topics, up to 20 levels
create temp table tp as
  select g, (select array_agg((array['a','b','','$x','é','ab'])[1+floor(random()*6)::int + 0*g*i] order by i)
               from generate_series(1, 1+floor(random()*20)::int + 0*g) i) t
    from generate_series(1,200000) g;
-- filter = topic with levels turned into '+', one level sometimes altered, then cut and '#' or a level added or dropped
create temp table ft as
select array_to_string(t,'/') t,
       case k when 0 then array_to_string(fl,'/')
              when 1 then array_to_string(fl[1:cut] || '{#}'::text[],'/')
              when 2 then array_to_string(fl[1:cut],'/')
              when 3 then array_to_string(fl || '{+}'::text[],'/')
              else array_to_string(fl || '{#}'::text[],'/') end f
from (select t, floor(random()*5)::int + 0*g k, floor(random()*(cardinality(t)+1))::int + 0*g cut,
        (select array_agg(case when random() < 0.3 then '+' when random() < 0.03 then 'zz' else l end order by i)
           from unnest(t) with ordinality u(l,i)) fl
      from tp) s;
delete from ft where f = '' or t = '';
select count(*) total, count(*) filter (where mqtt_topic_match(f,t)) matches,
       count(*) filter (where mqtt_topic_match(f,t) is distinct from mqtt_topic_match_new(f,t)) new_diff,
       count(*) filter (where mqtt_topic_match(f,t) is distinct from mqtt_topic_match_new_small(f,t)) small_diff
  from ft;
drop table ft, tp;
\echo == arbitrary strings, valid or not
-- arbitrary strings, valid or not, as both filter and topic
create temp table g as
select (select string_agg((array['a','/','/','+','#','$','b','é'])[1+floor(random()*8)::int + 0*g*i], '' order by i) from generate_series(1, 1+floor(random()*14)::int + 0*g) i) f,
       (select string_agg((array['a','/','/','a','b','$','b','é','#','+'])[1+floor(random()*(case when g%10=0 then 10 else 8 end))::int + 0*g*i], '' order by i) from generate_series(1, 1+floor(random()*14)::int + 0*g) i) t
from generate_series(1,600000) g;
select count(*) total, count(*) filter (where mqtt_topic_match(f,t)) matches,
       count(*) filter (where mqtt_topic_match(f,t) is distinct from mqtt_topic_match_new(f,t)) new_diff,
       count(*) filter (where mqtt_topic_match(f,t) is distinct from mqtt_topic_match_new_small(f,t)) small_diff
  from g;
drop table g;
\echo == long levels and long strings
-- long levels and long strings, so that the 256-character heads are crossed
create temp table tp as
  select g, (select array_agg(case when random() < 0.15 then repeat((array['a','b','é'])[1+floor(random()*3)::int], (random()*300)::int)
                                   else (array['a','b','','$x','é','ab'])[1+floor(random()*6)::int] end || left('', 0*g*i) order by i)
               from generate_series(1, 1+floor(random()*(case when g % 20 = 0 then 400 else 20 end))::int + 0*g) i) t
    from generate_series(1,60000) g;
create temp table ft as
select array_to_string(t,'/') t,
       case k when 0 then array_to_string(fl,'/')
              when 1 then array_to_string(fl[1:cut] || '{#}'::text[],'/')
              when 2 then array_to_string(fl[1:cut],'/')
              when 3 then array_to_string(fl || '{+}'::text[],'/')
              else array_to_string(fl || '{#}'::text[],'/') end f
from (select t, floor(random()*5)::int + 0*g k, floor(random()*(cardinality(t)+1))::int + 0*g cut,
        (select array_agg(case when random() < 0.3 then '+' when random() < 0.02 then 'zz' when random() < 0.02 then l || 'a' else l end order by i)
           from unnest(t) with ordinality u(l,i)) fl
      from tp) s;
delete from ft where f = '' or t = '';
select count(*) total, count(*) filter (where mqtt_topic_match(f,t)) matches,
       count(*) filter (where mqtt_topic_match(f,t) is distinct from mqtt_topic_match_new(f,t)) new_diff,
       count(*) filter (where mqtt_topic_match(f,t) is distinct from mqtt_topic_match_new_small(f,t)) small_diff,
       count(*) filter (where octet_length(f) > 256) long_filters, count(*) filter (where octet_length(t) > 256) long_topics,
       count(*) filter (where octet_length(f) > 256 and mqtt_topic_match(f,t)) long_filter_matches
  from ft;
\echo == by hand
-- hand-picked edges
select f, t, mqtt_topic_match(f,t) cur, mqtt_topic_match_new(f,t) new, mqtt_topic_match_new_small(f,t) small
  from (values ('#','$SYS/x'),('+/x','$SYS/x'),('$SYS/#','$SYS/x'),('$SYS/+','$SYS/x'),('a/#','a'),('a/#','a/'),('a/#','ab'),
               ('+','a'),('+','a/'),('+/+','a/'),('+/+','/'),('/','/'),('+','/'),('a/+','a'),('a/+','a/'),('+/#','a'),('+/#','$a'),
               ('a','a'),('a','A'),('',''),('a',''),('','a'),(null,'a'),('a',null),('+/b','a/b/c'),('a/+/#','a'),('a/+/#','a/b'),
               ('sport/+','sport/'),('sport/#','sport'),('é/+','é/ü'),('+/é','ü/é'),('+/é','ü/e')) v(f,t);
\echo == every string of up to 4 characters, as filter and as topic
with recursive s(v, n) as (
  select ''::text, 0
  union all
  select v || c, n + 1 from s, unnest(array['a','/','+','#','$','é']) c where n < 4)
select count(*) total, count(*) filter (where mqtt_topic_match(a.v, b.v)) matches,
       count(*) filter (where mqtt_topic_match(a.v, b.v) is distinct from mqtt_topic_match_new(a.v, b.v)) new_diff,
       count(*) filter (where mqtt_topic_match(a.v, b.v) is distinct from mqtt_topic_match_new_small(a.v, b.v)) small_diff
  from s a, s b;
