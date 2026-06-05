WITH
	energie_diff as (
	SELECT
		prev.jour_annee prev_jour,
		prev.heure prev_heure,
		anc.jour_annee anc_jour,
		anc.heure anc_heure,
		anc.irradiance-prev.irradiance diff_irr,
		anc.couvert_nuage-prev.couvert_nuage diff_couv,
		wh1.energie_produite-wh0.energie_produite produite,
		wh1.energie_consommee-wh0.energie_consommee consommee,
		wh1.energie_injectee-wh0.energie_injectee injectee
	FROM meteo prev
	INNER JOIN meteo anc
		ON prev.jour_annee >=  120 --(SELECT strftime('%j', 'now'))
		and anc.jour_annee < prev.jour_annee
	INNER JOIN onduleur wh0
	INNER JOIN onduleur wh1
		ON wh1.heure = wh0.heure + 3600 
		AND wh1.jour_annee = wh0.jour_annee
		AND wh1.jour_annee = anc.jour_annee
		AND wh1.heure = anc.heure
)
SELECT
	energie_diff.prev_jour,
	energie_diff.prev_heure,
	energie_diff.anc_jour,
	energie_diff.anc_heure,
	energie_diff.diff_couv,
	energie_diff.diff_irr,
	prev.irradiance,
	anc.irradiance,
	anc.irradiance*20*1.132*1.762*0.225 energie_estimee,
	energie_diff.produite,
	energie_diff.consommee
FROM meteo prev
INNER JOIN energie_diff
	ON prev.jour_annee = energie_diff.prev_jour
	AND prev.heure = energie_diff.prev_heure
INNER JOIN meteo anc
	ON anc.jour_annee = energie_diff.anc_jour
	AND anc.heure = energie_diff.anc_heure
INNER JOIN (
	SELECT
		prev_jour,
		prev_heure,
		min(abs(diff_irr)) diff_irr,
		min(abs(diff_couv)) diff_couv
	FROM energie_diff
	group by
		prev_jour,
		prev_heure
	) irr_proche
	ON irr_proche.prev_jour = prev.jour_annee
	AND irr_proche.prev_heure = prev.heure
	AND irr_proche.diff_irr = abs(energie_diff.diff_irr)
	AND irr_proche.diff_couv = abs(energie_diff.diff_couv)
ORDER BY
	energie_diff.prev_jour,
	energie_diff.prev_heure
;
