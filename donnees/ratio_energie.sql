-- ALTER TABLE meteo DROP COLUMN direction_vent;

CREATE TABLE IF NOT EXISTS ecart
(
	jour_annee INTEGER NOT NULL,
	heure INTEGER NOT NULL,
	periode INTEGER,
	energie_produite REAL,
	energie_consommee REAL,
	ratio_energie REAL,
	PRIMARY KEY (jour_annee, heure)
)
;

DELETE FROM onduleur WHERE jour_annee*24*3600+heure < 137*24*3600+62100;

-- DELETE FROM ecart;

INSERT OR REPLACE INTO ecart
	(jour_annee, heure, periode, energie_produite, energie_consommee)
	SELECT
		wh1.jour_annee prev_jour,
		wh1.heure prev_heure,
		(wh1.jour_annee*24*3600+wh1.heure)-(wh0.jour_annee*24*3600+wh0.heure) periode,
-- 		wh1.heure/3600 H,
		wh1.energie_produite-wh0.energie_produite produite,
		wh1.energie_consommee-wh0.energie_consommee consommee
	FROM onduleur wh0
	INNER JOIN onduleur wh1
		ON wh1.jour_annee*24*3600+wh1.heure = wh0.jour_annee*24*3600+wh0.heure+900
	ORDER BY
		wh1.jour_annee,
		wh1.heure
;

UPDATE ecart
SET ratio_energie = (
	SELECT
		prev.irradiance*20*1.132*1.762*0.225/ecart.energie_produite/4 ratio
	FROM meteo prev
	WHERE
		ecart.jour_annee*24*3600+ecart.heure = prev.jour_annee*24*3600+prev.heure
		AND ecart.energie_produite > 0
-- 		AND ecart.ratio_energie is null
)
;

COMMIT;

SELECT
	jour_annee,
	heure/3600.0,
	energie_produite*4,
	energie_consommee*4,
	ratio_energie
FROM ecart
WHERE
	energie_produite>0.0;

SELECT
	prev.jour_annee,
	prev.heure,
	ecart_a.ratio_energie/ecart_p.ratio_energie ratio_couvert
FROM meteo prev
INNER JOIN (
	SELECT
		prev.jour_annee,
		prev.heure,
		min(abs(ante.irradiance-prev.irradiance)) diff_irr
	FROM meteo prev
	INNER JOIN meteo ante ON
		ante.jour_annee = prev.jour_annee
		AND ante.heure =  prev.heure
		AND prev.jour_annee >=  139 --(SELECT strftime('%j', 'now'))
-- 		AND prev.heure >= (SELECT strftime('%H')*3600, 'now'))
		AND ante.jour_annee < prev.jour_annee
	GROUP BY
		prev.jour_annee,
		prev.heure
) meteo_diff ON
	meteo_diff.jour_annee = prev.jour_annee
	AND meteo_diff.heure = prev.heure
INNER JOIN meteo ante ON
	abs(ante.irradiance-prev.irradiance) = meteo_diff.diff_irr
INNER JOIN ecart ecart_p ON
	ecart_p.jour_annee = prev.jour_annee
	AND ecart_p.heure = prev.heure
INNER JOIN ecart ecart_a ON
	ecart_a.jour_annee = ante.jour_annee
	AND ecart_a.heure = ante.heure
	