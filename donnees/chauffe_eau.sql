CREATE TABLE IF NOT EXISTS chauffe_eau
(
	datation INTEGER NOT NULL,
	consigne REAL,
	temperature_eau REAL,
	en_chauffe BOOLEAN,
	PRIMARY KEY (datation)
);

SELECT date(datation,'unixepoch'),min(temperature_eau) temperature_min
	FROM chauffe_eau
	WHERE
		en_chauffe = TRUE
	GROUP BY 
		date(datation,'unixepoch');
		
SELECT avg(temperature_min) temperature_min_moy
FROM (
	SELECT min(temperature_eau) temperature_min
	FROM chauffe_eau
	WHERE
		en_chauffe = TRUE
	GROUP BY 
		date(datation,'unixepoch')
);

select strftime("%j", datetime(datation,'unixepoch')) from chauffe_eau;

select datetime(datation,'unixepoch') from chauffe_eau;

SELECT max(consigne)
FROM chauffe_eau
WHERE
	date(datation,'unixepoch') > "2026-07-22"
	;
	
SELECT datetime(datation,'unixepoch'), consigne, temperature_eau, en_chauffe
from chauffe_eau
;

select 
	datetime(datation,'unixepoch'),
	temperature_eau,
	delta_temp,
	avg(delta_temp) over(order by datation rows between 2 preceding and 2 following)*12 as delta_temp_moy,
	en_chauffe
from (
	select 
		ch2.datation,
		ch2.temperature_eau,
		ch2.temperature_eau - ch1.temperature_eau delta_temp, 
		ch1.en_chauffe
	from chauffe_eau ch1
	inner join chauffe_eau ch2
		on ch2.datation = ch1.datation+300
-- 	where
-- 		ch2.en_chauffe = true
-- 		and ch1.en_chauffe = true
)
;

select 
	(strftime('%H',ch2.datation,'unixepoch')*60 + strftime('%M',ch2.datation,'unixepoch'))*60 + strftime('%S',ch2.datation,'unixepoch') datation,
	avg(ch2.temperature_eau - ch1.temperature_eau) - avg(ch2.en_chauffe) * 16.15/12 energie_moy
from chauffe_eau ch1
inner join chauffe_eau ch2
	on ch2.datation = ch1.datation+300
group by
	time(ch2.datation,'unixepoch')
;

select 
	time(datation,'unixepoch'),
	min(temperature_eau)
from chauffe_eau
group by
	date(datation,'unixepoch')
;