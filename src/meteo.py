import logging
from dataclasses import dataclass
from datetime import datetime as dt, timezone
from queue import Full
from typing import List, Dict

import openmeteo_requests
import requests_cache
from openmeteo_requests import OpenMeteoRequestsError
from retry_requests import retry

from constantes import SecondesParHeure, LATITUDE_MIN, LATITUDE_MAX, LONGITUDE_MIN, LONGITUDE_MAX, VERTICAL, \
    HeuresParJour, QuartHeureParHeure, SecondesParQuartHeure
from tache import SuiviPeriodique

logger = logging.getLogger(__name__)

DureePrevisionPassee = 8

@dataclass
class Prevision:
    datation:int
    temperature:float
    vitesse_vent:float
    irradiance:float
    jour:bool


class SuiviMeteo(SuiviPeriodique):
    """
    Suivi périodique des prévisions météorologiques.

     Récupère sur l'API OpenMeteo les données nécessaires à l'estimation
     du fonctionnement de l'installation.
     Les prévisions sont déterminées en fonction :
     - des coordonnées de l'installation
     - de l'orientation du champ photovoltaïque
     Prends en compte le temps de calcul des prévisions pour accéder aux données les plus récentes.
     Récupère les prévisions par quart d'heure (rafraichies une fois par heure)
     """
    def __init__(self):
        super().__init__(SecondesParHeure)
        # Elements de configuration
        self.nom:str = ""
        self.url = ""
        self.duree_calcul = 0
        self.latitude = 0.0
        self.longitude = 0.0
        self.inclinaison = 0
        self.azimuth = 0
        # Attribut de fonctionnement
        cache_session = requests_cache.CachedSession('.cache', expire_after=900)
        retry_session = retry(cache_session, retries=0, backoff_factor=0.2)
        self.openmeteo = openmeteo_requests.Client(session=retry_session)
        self.previsions:List[Prevision] = []
        self.etat:Dict[str,str] = {}

    def configurer(self, configurations:Dict[str,Dict[str,str]]) -> None:
        logger.info("Configuration du suivi météo")
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["nom","url","duree_calcul"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur(element, valeur_str)

    def definir_installation(self, configurations:Dict[str,Dict[str,str]]) -> None:
        """
        Applique les paramètres

        :param valeurs: Dictionnaire de valeurs
        """
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["latitude","longitude","inclinaison","azimuth"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur_installation(element, valeur_str)

    def changer_valeur(self, element, valeur_str) -> str:
        match element:
            case "nom":
                self.nom = valeur_str
            case "url":
                self.url = valeur_str
            case "duree_calcul":
                # Temps de calcul de prévisions météo sur OpenMeteo
                self.duree_calcul = int(valeur_str)
        return ""

    def changer_valeur_installation(self, element, valeur_str) -> str:
        message:str = ""
        match element:
            case "latitude":
                valeur = float(valeur_str)
                if LATITUDE_MIN < valeur < LATITUDE_MAX:
                    self.latitude = valeur
                else:
                    message = f'La latitude doit être comprise entre {LATITUDE_MIN}° et {LATITUDE_MAX}°'
            case "longitude":
                valeur = float(valeur_str)
                if LONGITUDE_MIN < valeur < LONGITUDE_MAX:
                    self.longitude = valeur
                else:
                    message = f'La longitude doit être comprise entre {LONGITUDE_MIN}° et {LONGITUDE_MAX}°'
            case "inclinaison":
                valeur = int(valeur_str)
                if 0 < valeur < VERTICAL:
                    self.inclinaison = valeur
                else:
                    message = f"L'inclinaison doit être comprise entre 0 et {VERTICAL}°"
            case "azimuth":
                valeur = int(valeur_str)
                if -180 < valeur < 180:
                    self.azimuth = valeur
                else:
                    message = f"L'azimuth doit être comprise entre -180 et +180°"
        return message

    def lire_previsions(self, heure_prevision) -> List[Prevision]:
        """
        Récupère les dernières prévisions météo calculées avec une précision d'un quart d'heure

        Récupère les prévisions sur 24h une fois par jour.
        Limite le renouvellement des prévisions aux heures de la journée

        :param heure_prevision:
        """
        previsions:List[Prevision] = []
        duree:int = HeuresParJour * QuartHeureParHeure

        try:
            params = {
                "latitude": self.latitude,
                "longitude": self.longitude,
                "models": "meteofrance_seamless",
                "minutely_15": ["temperature_2m", "wind_speed_10m", "global_tilted_irradiance", "is_day"],
                "timezone": "GMT",
                "tilt": 44,
                "azimuth": -55,
                "forecast_minutely_15": duree,
                "past_minutely_15": DureePrevisionPassee,
            }
            reponses = self.openmeteo.weather_api(self.url, params=params)

            # Récupérer les données par 1/4h
            horaires = reponses[0].Minutely15()
            for i,datation in enumerate(range(horaires.Time(), horaires.TimeEnd(), horaires.Interval())):
                temperature:float = horaires.Variables(0).Values(i)
                vitesse_vent:float = horaires.Variables(1).Values(i)
                irradiance:float = horaires.Variables(2).Values(i)
                jour:bool = bool(horaires.Variables(3).Values(i))
                prevision : Prevision = Prevision(datation, temperature, vitesse_vent, irradiance, jour)
                previsions.append(prevision)
        except OpenMeteoRequestsError as e:
            logger.error(f"Erreur Open-Meteo : {e}")
        except Exception as e:
            logger.error(f"Erreur Open-Meteo : {e}")
        return previsions

    def run(self) -> None:
        """
        Tache de suivi des prévisions via l'API open-meteo

        Cadence la collecte des prévisions météo et les diffuse
        """
        logger.info("Lancement de la tache de suivi de la meteo")
        # Cadencer les prévisions météo
        maintenant = dt.now(tz=timezone.utc).timestamp()
        echeance = (maintenant // self.periode) * self.periode
        echeance += self.duree_calcul
        try:
            while not self.arret.is_set():
                maintenant = dt.now(tz=timezone.utc).timestamp()
                logger.info(f"Previsions - maintenant: {dt.fromtimestamp(maintenant).strftime('%Y-%m-%d %H:%M:%S')}")
                # Recupérer les prévisions au lancement
                try:
                    previsions = self.lire_previsions(maintenant)
                    if len(previsions):
                        self.previsions = previsions
                        for client in self.clients:
                            try:
                                client.queue.put(previsions)
                            except Full as erreur:
                                logger.exception(f"Météo - La file du client {client.name} est pleine - {erreur}")
                except Exception as e:
                    logger.error(f"Tache meteo : {e}")
                finally:
                    echeance += self.periode
                    logger.debug(
                        f"Previsions - prochaine échéance: {dt.fromtimestamp(echeance).strftime('%Y-%m-%d %H:%M:%S')}")
                    delai = echeance - maintenant
                    self.arret.wait(delai)
        except:
            logger.info("Tache météo arrêtée")

    def lire_etat(self, datation:int) -> Dict[str, str]:
        for prevision in self.previsions:
            if prevision.datation//SecondesParQuartHeure == datation//SecondesParQuartHeure:
                self.etat["Température"] = f"{round(prevision.temperature)} °C"
                self.etat["Vitesse du vent"] = f"{round(prevision.vitesse_vent,1)} Km/h"
                break
        return self.etat
