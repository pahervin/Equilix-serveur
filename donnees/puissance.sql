SELECT
	heure/3600,
	avg(puissance_onduleur) puissance_compteur,
	avg(puissance_compteur) puissance_compteur
FROM puissance
GROUP BY
	heure/3600
;

SELECT
	*
FROM meteo
inner JOIN meteo
