import ast
import copy
import logging
import os
import sqlite3
import sys
import time
from abc import abstractmethod
from configparser import ConfigParser
from dataclasses import dataclass, asdict
from datetime import datetime as dt, timezone, timedelta
from enum import Enum
from logging.handlers import TimedRotatingFileHandler
from operator import attrgetter
from queue import Queue
from threading import Thread, Semaphore, Event
from typing import Any, List, Dict

from fastapi import FastAPI
import ariston
import openmeteo_requests
import requests_cache
import uvicorn
from ariston.const import LuxPlantMode
from dateutil import tz
from retry_requests import retry
from sunspec2.modbus.client import SunSpecModbusClientDeviceTCP, SunSpecModbusClientException

DureePrevisionPassee = 8

QuartHeureParHeure:int = 4

SecondesParHeure:int = 3600
SecondesParQuartHeure:int = SecondesParHeure // QuartHeureParHeure
SecondesParMinute:int = 60
HeuresParJour:int = 24
SecondesParJour:int = (HeuresParJour * SecondesParHeure)
GrammeParLitre:int = 1000
JouleParGrammeKelvin:float = 4.18
EnergieParDegreLitre:float = JouleParGrammeKelvin * GrammeParLitre / SecondesParHeure
PrecisionTemperatureChauffeEau = 1.5


class ModeEnergie(Enum):
    Indefini = 0
    Minimal = 1
    HeureCreuseMajoritaire = 2
    HeureCreuseEtSolaire =  3
    SolaireMajoritaire = 4
    SolaireSeul = 5

@dataclass
class ReleveCompteur:
    datation:int = 0
    puissance:float = 0.0
    cumul_consomme:float = 0.0
    cumul_injecte:float = 0.0

@dataclass
class ReleveOnduleur:
    datation:int = 0
    puissance:float = 0.0
    cumul_energie:float = 0.0

@dataclass
class PeriodeEnergie:
    debut:int
    fin:int
    mode_energie:ModeEnergie

@dataclass
class Prevision:
    datation:int
    temperature:float
    vitesse_vent:float
    irradiance:float
    jour:bool

@dataclass
class Cumuls:
    datation:int = 0
    produite:float = 0.0
    consommee:float = 0.0
    injectee:float = 0.0

@dataclass
class Puissances:
    datation:int = 0
    onduleur:float = 0.0
    compteur:float = 0.0

@dataclass
class Energie:
    heure:int = 0
    solaire:float = 0.0
    heures_creuses:float = 0.0
    planifiee:float = 0.0

@dataclass
class ChauffeEau:
    datation:int = 0
    temperature_consigne:float = 0.0
    temperature_eau:float = 0.0
    en_chauffe:bool = False

class TacheArretable(Thread):
    def __init__(self):
        super().__init__()
        self.clients:List[TacheFile] = []
        self.arret = Event()

    def arreter(self) -> None:
        self.arret.set()

    def abonner(self, clients:List[TacheFile]) -> None:
        self.clients = clients


class SuiviPeriodique(TacheArretable):
    def __init__(self, periode:int=1):
        super().__init__()
        self.periode = periode
        self.arret = Event()

    def definir_periode(self, periode:int) -> None:
        self.periode = periode


class TacheFile(TacheArretable):
    def __init__(self, taille_file:int=1):
        super().__init__()
        self.queue = Queue(taille_file)

    def arreter(self) -> None:
        super().arreter()
        self.queue.shutdown()


class Configuration(Dict[str,Dict[str,str]]):
    """Configuration du pilotage des équipements en domotique"""
    fichier_config = f"./GEN24-balancer.properties"

    def __init__(self):
        super().__init__()
        self.parser = None
        # self.installation:Dict[str,Any] = {}
        # self.onduleur:Dict[str,Any] = {}
        # self.compteur:Dict[str,Any] = {}
        # self.meteo:Dict[str,Any] = {}
        # self.stockage:Dict[str,Any] = {}
        # self.journal:Dict[str,Any] = {}

    def charger(self) -> None:
        self.parser = ConfigParser()
        self.parser.read(Configuration.fichier_config)
        for section in self.parser.sections():
            self[section] = dict(self.parser.items(section))


class SuiviCompteur(SuiviPeriodique):
    """Compteur consultable via ModBus en TCP"""

    def __init__(self):
        super().__init__()
        self.adresse_ip:str = "127.0.0.1"
        self.port:int = 502
        self.modbus_id:int = 1
        self.semaphore = Semaphore()
        self.modbus:SunSpecModbusClientDeviceTCP = None
        self.compteur = None
        self.releve:ReleveCompteur = ReleveCompteur()

    def configurer(self, configuration:Dict[str,str]) -> None:
        logger.debug("Configuration du compteur")
        for cle in ["adresse_ip","port_ip","modbus_id","periode_suivi"]:
            if not cle in configuration:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        self.adresse_ip = configuration["adresse_ip"]
        self.port = int(configuration["port_ip"])
        self.modbus_id = int(configuration["modbus_id"])
        self.periode = int(configuration["periode_suivi"])
        self.modbus = SunSpecModbusClientDeviceTCP(self.modbus_id, self.adresse_ip, self.port)
        self.semaphore.acquire()
        self.modbus.scan()
        self.compteur = self.modbus.ac_meter_an_or_ab_float[0]
        self.semaphore.release()
        logger.info(f"Compteur configuré")

    def run(self) -> None:
        logger.info("Lancement de la tache de suivi du compteur")
        maintenant = dt.now(tz=timezone.utc).timestamp()
        echeance = (maintenant // self.periode) * self.periode
        while not self.arret.is_set():
            maintenant = dt.now(tz=timezone.utc).timestamp()
            echeance += self.periode
            delai = echeance - maintenant
            logger.debug(f"Compteur - prochaine échéance: {dt.fromtimestamp(echeance).strftime('%Y-%m-%d %H:%M:%S')}")
            self.arret.wait(delai)
            try:
                self.semaphore.acquire()
                self.compteur.read()
                puissance = copy.deepcopy(self.compteur.W.value)
                cumul_consomme = copy.deepcopy(self.compteur.TotWhImp.value)
                cumul_injecte = copy.deepcopy(self.compteur.TotWhExp.value)
                self.releve = ReleveCompteur(int(echeance), puissance, cumul_consomme, cumul_injecte)
                for client in self.clients:
                    if client:
                        client.queue.put(self.releve)
            except SunSpecModbusClientException as e:
                # TODO gérer les pertes de connection
                logger.error(f"Perte de communication avec le compteur {e}")
                self.modbus.disconnect()
                self.modbus.connect()
            except Exception as e:
                logger.error(f"Lecture de la puissance au compteur : {e}")
            finally:
                self.semaphore.release()
            logger.debug(f"Compteur - puissance mesurée : {self.releve.puissance}")
        logger.info("Tache compteur arrêtée")

class SuiviOnduleur(SuiviPeriodique):
    """Onduleur pilotable via ModBus en TCP"""

    def __init__(self):
        super().__init__()
        self.adresse_ip:str = "127.0.0.1"
        self.port:int = 502
        self.modbus_id:int = 1
        self.semaphore = Semaphore()
        self.modbus:SunSpecModbusClientDeviceTCP = None
        self.capacite = None
        self.configuration = None
        self.etat = None
        self.controles = None
        self.onduleur = None
        self.regulateur = None
        self.releve:ReleveOnduleur = ReleveOnduleur()

    def configurer(self, configuration:Dict[str,str]) -> None:
        logger.debug("Configuration de l'onduleur")
        for cle in ["adresse_ip","port_ip","modbus_id","periode_suivi"]:
            if not cle in configuration:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        self.adresse_ip = configuration["adresse_ip"]
        self.port = int(configuration["port_ip"])
        self.modbus_id = int(configuration["modbus_id"])
        self.periode = int(configuration["periode_suivi"])
        self.modbus = SunSpecModbusClientDeviceTCP(self.modbus_id, self.adresse_ip, self.port)
        self.semaphore.acquire()
        self.modbus.scan()
        self.capacite = self.modbus.nameplate[0]
        self.configuration = self.modbus.settings[0]
        self.etat = self.modbus.status[0]
        self.controles = self.modbus.controls[0]
        self.onduleur = self.modbus.inverter_single_phase_float[0]
        self.regulateur = self.modbus.mppt[0]
        self.capacite.read()
        self.configuration.read()
        self.etat.read()
        self.controles.read()
        self.semaphore.release()
        logger.info(f"Onduleur configuré")

    def run(self) -> None:
        logger.info("Lancement de la tache de suivi de l'onduleur")
        maintenant = dt.now(tz=timezone.utc).timestamp()
        echeance = (maintenant // self.periode) * self.periode
        while not self.arret.is_set():
            maintenant = dt.now(tz=timezone.utc).timestamp()
            echeance += self.periode
            delai = echeance - maintenant
            logger.debug(f"Onduleur - prochaine échéance: {dt.fromtimestamp(echeance).strftime('%Y-%m-%d %H:%M:%S')}")
            self.arret.wait(delai)
            try:
                self.semaphore.acquire()
                self.onduleur.read()
                puissance =  copy.deepcopy(self.onduleur.W.value)
                cumul = copy.deepcopy(self.onduleur.WH.value)
                self.releve = ReleveOnduleur(int(echeance), puissance, cumul)
                for client in self.clients:
                    if client:
                        client.queue.put(self.releve)
            except SunSpecModbusClientException as e:
                # TODO gérer les pertes de connection
                logger.error(f"Perte de communication avec l'onduleur {e}")
                self.modbus.disconnect()
                self.modbus.connect()
            except Exception as e:
                logger.error(f"Lecture de la puissance produite : {e}")
            finally:
                self.semaphore.release()
            logger.debug(f"Onduleur - puissance produite : {self.releve.puissance}")
        logger.info("Tache onduleur arrêtée")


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
        self.url = ""
        self.duree_calcul = 0
        self.latitude = 0.0
        self.longitude = 0.0
        self.inclinaison = 0
        self.azimuth = 0

        cache_session = requests_cache.CachedSession('.cache', expire_after=900)
        retry_session = retry(cache_session, retries=5, backoff_factor=0.2)
        self.openmeteo = openmeteo_requests.Client(session=retry_session)
        self.heure_coucher:int = HeuresParJour
        self.previsions:List[Prevision] = []

    def configurer(self, configuration:Dict[str,str]) -> None:
        logger.info("Configuration du suivi météo")
        for cle in ["url","duree_calcul"]:
            if not cle in configuration:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for entree,valeur in configuration.items():
            match entree:
                case "url":
                    self.url = valeur
                case "duree_calcul":
                    # Temps de calcul de prévisions météo sur OpenMeteo
                    self.duree_calcul = int(valeur)

    def definir_installation(self, configuration:Dict[str,str]) -> None:
        """
        Applique les paramètres

        :param configuration: Dictionnaire de valeurs
        """
        for cle in ["latitude","longitude","inclinaison","azimuth"]:
            if not cle in configuration:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for entree,valeur in configuration.items():
            match entree:
                case "latitude":
                    self.latitude = float(valeur)
                case "longitude":
                    self.longitude = float(valeur)
                case "inclinaison":
                    self.inclinaison = int(valeur)
                case "azimuth":
                    self.azimuth = int(valeur)

    def lire_previsions(self, heure_prevision) -> None:
        """
        Récupère les dernières prévisions météo calculées avec une précision d'un quart d'heure

        Récupère les prévisions sur 24h une fois par jour.
        Limite le renouvellement des prévisions aux heures de la journée

        :param heure_prevision:
        """
        duree:int = 0
        heure = dt.fromtimestamp(heure_prevision).timetuple().tm_hour
        # Initier les prévisions au démarrage de l'appli
        if self.heure_coucher == HeuresParJour:
            heure = 0
        if heure == 0:
            # Demander les prévisions sur 24h
            duree = HeuresParJour * QuartHeureParHeure
        elif self.heure_coucher > heure:
            # Demander les prévisions jusqu'au coucher du soleil
            duree = (self.heure_coucher - heure + 1) * QuartHeureParHeure
        else:
            # Demander les previsions de l'heure suivante
            duree = 2 * QuartHeureParHeure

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
            jour_avant:bool = False
            self.previsions.clear()
            for i,datation in enumerate(range(horaires.Time(), horaires.TimeEnd(), horaires.Interval())):
                temperature:float = horaires.Variables(0).Values(i)
                vitesse_vent:float = horaires.Variables(1).Values(i)
                irradiance:float = horaires.Variables(2).Values(i)
                jour:bool = bool(horaires.Variables(3).Values(i))
                prevision : Prevision = Prevision(datation, temperature, vitesse_vent, irradiance, jour)
                self.previsions.append(prevision)
                if heure == 0 and jour_avant and not jour:
                    self.heure_coucher = dt.fromtimestamp(datation, timezone.utc).timetuple().tm_hour
                jour_avant = jour
        except Exception as e:
            logger.error(f"Erreur Open-Meteo : {e}")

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
        while not self.arret.is_set():
            maintenant = dt.now(tz=timezone.utc).timestamp()
            logger.debug(f"Previsions - maintenant: {dt.fromtimestamp(maintenant).strftime('%Y-%m-%d %H:%M:%S')}")
            # Recupérer les prévisions au lancement
            try:
                self.lire_previsions(maintenant)
                if len(self.previsions):
                    for client in self.clients:
                        client.queue.put(self.previsions)
                echeance += self.periode
                logger.debug(
                    f"Previsions - prochaine échéance: {dt.fromtimestamp(echeance).strftime('%Y-%m-%d %H:%M:%S')}")
                delai = echeance - maintenant
                self.arret.wait(delai)
            except Exception as e:
                logger.error(f"Tache meteo : {e}")
        logger.info("Tache météo arrêtée")


class Stockage(TacheFile):
    def __init__(self):
        super().__init__(0)
        self.db_file_path:str = ""
        self.connexion:sqlite3.Connection = None
        self.semaphore = Semaphore()

    def configurer(self, configuration:Dict[str,str]):
        logger.debug("Configuration du stockage en BdD")
        if "fichier_bdd" in configuration:
            self.db_file_path = configuration["fichier_bdd"]
        else:
            logger.fatal(f"{__class__.__name__} : propriété 'fichier_bdd' absente de la configuration")
        self.connexion = sqlite3.connect(':memory:', check_same_thread=False)

    def charger_sauvegarde(self) -> None:
        try:
            self.semaphore.acquire()
            connexion_fichier = sqlite3.connect(self.db_file_path, check_same_thread=True)
            connexion_fichier.backup(self.connexion)
            connexion_fichier.close()
            logger.info(f"Sauvegarde chargée en mémoire à partir de {self.db_file_path}")
        except sqlite3.DatabaseError:
            logger.info("Aucune sauvegarde existante trouvée.")
        finally:
            self.semaphore.release()

    def sauvegarder(self) -> None:
        #TODO Rotation annuelle du fichier de BdD
        try:
            logger.debug(f"Lancemement de la sauvegarde dans {self.db_file_path}")
            connexion_fichier = sqlite3.connect(self.db_file_path, check_same_thread=True)
            self.connexion.backup(connexion_fichier)
            connexion_fichier.close()
            logger.info(f"Sauvegarde enregistrée dans {self.db_file_path}")
        except sqlite3.DatabaseError:
            logger.error("La sauvegarde de la BdD a échouée")

    def fermer(self) -> None:
        try:
            self.semaphore.acquire()
            self.connexion.close()
            logger.info("Fermeture de la BdD")
        except sqlite3.OperationalError:
            logger.error("La fermeture de la base en memoire a échoué")
        finally:
            self.semaphore.release()

    def creer_table_puissance(self) -> None:
        self.semaphore.acquire()
        curseur = self.connexion.cursor()
        curseur.execute('''
                        CREATE TABLE IF NOT EXISTS puissance
                        (
                            heure INTEGER NOT NULL PRIMARY KEY,
                            puissance_onduleur REAL,
                            puissance_compteur REAL
                        )
                    ''')
        self.connexion.commit()
        self.semaphore.release()

    def creer_table_onduleur(self) -> None:
        self.semaphore.acquire()
        curseur = self.connexion.cursor()
        curseur.execute('''
                        CREATE TABLE IF NOT EXISTS onduleur
                        (
                            jour_annee INTEGER NOT NULL,
                            heure INTEGER NOT NULL,
                            energie_produite REAL,
                            energie_consommee REAL,
                            energie_injectee REAL,
                            PRIMARY KEY (jour_annee, heure)
                        )
                    ''')
        self.connexion.commit()
        self.semaphore.release()

    def creer_table_meteo(self) -> None:
        self.semaphore.acquire()
        curseur = self.connexion.cursor()
        curseur.execute('''
                        CREATE TABLE IF NOT EXISTS meteo
                        (
                            jour_annee INTEGER NOT NULL,
                            heure INTEGER NOT NULL,
                            temperature REAL NOT NULL,
                            irradiance REAL NOT NULL,
                            vitesse_vent REAL NOT NULL,
                            mise_a_jour TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                            PRIMARY KEY (jour_annee, heure)
                        )
                    ''')
        self.connexion.commit()
        self.semaphore.release()

    def creer_table_ecart(self) -> None:
        self.semaphore.acquire()
        curseur = self.connexion.cursor()
        curseur.execute('''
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
                    ''')
        self.connexion.commit()
        self.semaphore.release()

    def creer_table_chauffe_eau(self) -> None:
        self.semaphore.acquire()
        curseur = self.connexion.cursor()
        curseur.execute('''
                        CREATE TABLE IF NOT EXISTS chauffe_eau
                        (
                            datation INTEGER NOT NULL,
                            consigne REAL,
                            temperature_eau REAL,
                            en_chauffe BOOLEAN,
                            PRIMARY KEY (datation)
                        )
                    ''')
        self.connexion.commit()
        self.semaphore.release()

    def run(self) -> None:
        logger.info("Lancement de la tache de stockage en BdD")
        while not self.arret.is_set():
            try:
                donnees = self.queue.get()
                self.semaphore.acquire()
                match type(donnees).__name__:
                    case Puissances.__name__:
                        self.stocker_puissances(donnees)
                    case Cumuls.__name__:
                        self.stocker_cumuls(donnees)
                        # Sauvegarde quotidienne de la base
                        cumul:Cumuls = donnees
                        if cumul.datation % SecondesParJour == 0:  # Il est 0h UTC
                            self.sauvegarder()
                            self.initier_journee(cumul.datation)
                    case ChauffeEau.__name__:
                        self.stocker_chauffe_eau(donnees)
                    case list.__name__:
                        match type(donnees[0]).__name__:
                            case Prevision.__name__:
                                self.stocker_meteo(donnees)
            except Exception as e:
                logger.error(f"Tache Stockage : {e}")
            finally:
                self.semaphore.release()
        logger.info("Tache Stockage arrêtée")

    def stocker_puissances(self, puissance:Puissances) -> None:
        try:
            curseur = self.connexion.cursor()

            # Stockage des données solaires
            curseur.execute(
                '''
                INSERT OR REPLACE INTO puissance
                VALUES (:heure, :puissance_onduleur, :puissance_compteur)
                ''',
                {
                    "heure": puissance.datation % SecondesParJour,
                    "puissance_onduleur": puissance.onduleur,
                    "puissance_compteur": puissance.compteur
                }
            )
            self.connexion.commit()
        except Exception as e:
            logger.error(f"Erreur stockage puissance : {e}")

    def stocker_cumuls(self, cumuls:Cumuls) -> None:
        try:
            curseur = self.connexion.cursor()
            # Stockage des données solaires
            curseur.execute(
                '''
                INSERT OR REPLACE INTO onduleur
                VALUES (:jour_annee, :heure, :energie_produite, :energie_consommee, :energie_injectee)
                ''',
                {
                    "jour_annee": dt.fromtimestamp(cumuls.datation, timezone.utc).timetuple().tm_yday,
                    "heure": cumuls.datation % SecondesParJour,
                    "energie_produite": cumuls.produite,
                    "energie_consommee": cumuls.consommee,
                    "energie_injectee": cumuls.injectee
                }
            )
            self.connexion.commit()
        except Exception as e:
            logger.error(f"Erreur stockage onduleur : {e}")

    def stocker_chauffe_eau(self, chauffe_eau:ChauffeEau) -> None:
        try:
            curseur = self.connexion.cursor()
            # Stockage des données solaires
            curseur.execute(
                '''
                INSERT OR REPLACE INTO chauffe_eau
                VALUES (:datation, :consigne, :temperature_eau, :en_chauffe)
                ''',
                {
                    "datation": chauffe_eau.datation,
                    "consigne": chauffe_eau.temperature_consigne,
                    "temperature_eau": chauffe_eau.temperature_eau,
                    "en_chauffe": chauffe_eau.en_chauffe
                }
            )
            self.connexion.commit()
        except Exception as e:
            logger.error(f"Erreur stockage onduleur : {e}")

    def definir_energies(self, datation:int, periode:int) -> None:
        try:
            jour = dt.fromtimestamp(datation, timezone.utc).timetuple().tm_yday
            heure = datation % SecondesParJour
            curseur = self.connexion.cursor()
            curseur.execute(
                '''
                INSERT OR REPLACE INTO ecart
                    (jour_annee, heure, periode, energie_produite, energie_consommee)
                    SELECT
                        wh1.jour_annee prev_jour,
                        wh1.heure prev_heure,
                        (wh1.jour_annee*24*3600+wh1.heure)-(wh0.jour_annee*24*3600+wh0.heure),
                        wh1.energie_produite-wh0.energie_produite,
                        wh1.energie_consommee-wh0.energie_consommee
                    FROM onduleur wh0
                    INNER JOIN onduleur wh1
                        ON wh1.jour_annee*24*3600 + wh1.heure >= wh0.jour_annee*24*3600 + wh0.heure + :periode
                        AND wh1.jour_annee = :jour
                        AND wh1.heure = :heure
                ''',
                {
                    'jour':jour,
                    'heure':heure,
                    'periode':periode
                }
            )
            self.connexion.commit()
        except Exception as e:
            logger.error(f"Erreur stockage ecarts : {e}")

    def definir_ratio(self, coefficient: float) -> None:
        try:
            curseur = self.connexion.cursor()
            curseur.execute(
                '''
                UPDATE ecart
                SET ratio_energie = (
                    SELECT
                        prev.irradiance * :coefficient / ecart.energie_produite
                    FROM meteo prev
                    WHERE
                        ecart.jour_annee*24*3600+ecart.heure = prev.jour_annee*24*3600+prev.heure
                        AND ecart.energie_produite > 0
                        AND ecart.ratio_energie is null
                )
                ''',
                {
                    'coefficient':coefficient
                }
            )
            self.connexion.commit()
        except Exception as e:
            logger.error(f"Erreur stockage ecarts : {e}")

    def stocker_meteo(self, previsions) -> None:
        try:
            curseur = self.connexion.cursor()
            # Stockage des données météo horaires (GMT+0)
            for prevision in previsions:
                if prevision.jour:
                    curseur.execute(
                        '''
                        INSERT OR REPLACE INTO meteo
                        VALUES (
                            :jour_annee,
                            :heure,
                            :temperature,
                            :irradiance,
                            :vitesse_vent,
                            :mise_a_jour
                        )
                        ''',
                        {
                            "jour_annee": dt.fromtimestamp(prevision.datation, tz=timezone.utc).timetuple().tm_yday,
                            "heure": prevision.datation % SecondesParJour,
                            "temperature": prevision.temperature,
                            "irradiance": prevision.irradiance,
                            "vitesse_vent": prevision.vitesse_vent,
                            "mise_a_jour": dt.now(tz=timezone.utc).timestamp()
                        }
                    )

            self.connexion.commit()
            logger.debug("Données météo stockées en mémoire (GMT+0).")
        except Exception as e:
            logger.error(f"Erreur stockage meteo : {e}")

    def initier_journee(self, datation:int) -> None:
        cursor = self.connexion.cursor()
        # Vider la table des puissances
        cursor.execute('''
            DELETE FROM puissance
        ''')
        self.connexion.commit()

    def tronquer_chauffe_eau(self, datation:int) -> None:
        self.semaphore.acquire()
        cursor = self.connexion.cursor()
        jour = dt.fromtimestamp(datation, tz=timezone.utc).timetuple().tm_yday
        cursor.execute(
            '''
            DELETE FROM chauffe_eau
            WHERE 
                datation < :datation
            ''',
            {
                "datation": datation
            })
        self.connexion.commit()
        self.semaphore.release()

    def obtenir_temperature_eau_min(self) -> float:
        self.semaphore.acquire()
        cursor = self.connexion.cursor()
        self.execute = cursor.execute('''
            SELECT avg(temperature_min) temperature_min_moy
            FROM (
                SELECT min(temperature_eau) temperature_min
                FROM chauffe_eau
                WHERE
                    en_chauffe = TRUE
                GROUP BY 
                    strftime("%F", datetime(datation,'unixepoch'))
            )
        ''')
        temperature_min = cursor.fetchone()[0]
        self.semaphore.release()
        return temperature_min

    def obtenir_temperature_consigne(self, datation_min) -> float:
        self.semaphore.acquire()
        cursor = self.connexion.cursor()
        self.execute = cursor.execute(
            '''
            SELECT max(consigne) consigne
            FROM chauffe_eau
            WHERE
                datation > :datation_min
            ''',
            {
              "datation_min" : datation_min
            })
        consigne = cursor.fetchone()[0]
        self.semaphore.release()
        return consigne


class Equipement(TacheFile):

    @dataclass
    class Action:
        commande:str = 'vide'
        valeur:Any = 0.0

    def __init__(self, nom:str):
        super().__init__()
        self.nom:str = nom
        self.puissance_max:float = 0.0
        self.heure_modif:int = int(dt.now(tz=timezone.utc).timestamp())
        self.priorite:int = 1
        self.marge_activation:float = 0.0
        self.demande_energie:float = 0.0
        self.puissance_consommee:float = 0.0
        self.en_fonctionnement:bool = False

    @abstractmethod
    def configurer(self, configuration:Dict[str,Any]) -> None:
        pass

    @abstractmethod
    def estimer_demande(self, datation:int) -> None:
        pass

    @abstractmethod
    def reserver_energie(self, energies: List[Energie], solaire_pur:bool) -> None:
        pass

    @abstractmethod
    def reduire_puissance(self, puissance_disponible: float, mode_energie:ModeEnergie) -> float:
        pass

    @abstractmethod
    def augmenter_puissance(self, puissance_disponible:float, mode_energie:ModeEnergie) -> float:
        pass


class ConsommationDeFond(Equipement):

    def __init__(self,nom:str):
        super().__init__(nom)

    def configurer(self, configuration:Dict[str,str]) -> None:
        logger.info("Configuration de la consommation de fond")
        for cle in ["puissance","priorite"]:
            if not cle in configuration:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        self.puissance_max = float(configuration["puissance"])
        self.priorite = int(configuration["priorite"])
        self.puissance_consommee = float(self.puissance_max)

    def estimer_demande(self, datation:int) -> None:
        self.demande_energie = self.puissance_max

    def reserver_energie(self, energies: List[Energie], solaire_pur:bool) -> None:
        tranche_energie = self.puissance_max / QuartHeureParHeure
        for energie in energies:
            energie_estimee:float = energie.solaire
            if not solaire_pur:
                energie_estimee += energie.heures_creuses
            if energie_estimee-energie.planifiee > tranche_energie:
                energie.planifiee += tranche_energie

    def reduire_puissance(self, puissance_disponible: float, mode_energie:ModeEnergie) -> float:
        return 0.0

    def augmenter_puissance(self, puissance_disponible: float, mode_energie:ModeEnergie) -> float:
        return self.puissance_max

    def run(self) -> None:
        logger.info("Consommation de fond - Tache éphémère")
        self.estimer_demande(None)


class EquipementToutOuRien(Equipement):

    def __init__(self,nom:str):
        super().__init__(nom)

    def reduire_puissance(self, puissance_disponible: float, mode_energie:ModeEnergie) -> float:
        puissance_liberee:float = 0.0
        if puissance_disponible < 0.0 and self.en_fonctionnement:
            puissance_liberee = self.puissance_consommee
        return puissance_liberee

    def augmenter_puissance(self, puissance_disponible: float, mode_energie:ModeEnergie) -> float:
        puissance_reservable = 0.0
        if puissance_disponible > self.puissance_max * (1.0 + self.marge_activation/100.0) and not self.en_fonctionnement :
            # Affecter la puissance necessaire à l'équipement
            puissance_reservable = self.puissance_max
        return puissance_reservable


class EquipementAriston(EquipementToutOuRien):
    def __init__(self, nom:str, stockage:Stockage) -> None:
        super().__init__(nom)
        self.semaphore = Semaphore()
        self.temperature_eau:float = 0.0
        self.temperature_consigne : float = 0.0
        self.stockage:Stockage = stockage

    def configurer(self, configuration:Dict[str,str]) -> None:
        logger.info(f"Configuration de l'équipement Ariston")
        for cle in ["username","password","gateway","capacite","puissance","temperature_max","temperature_jour","temperature_min","periode_suivi","marge_activation","priorite"]:
            if not cle in configuration:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        self.username:str =  configuration["username"]
        self.password:str = configuration["password"]
        self.gateway:str = configuration["gateway"]
        self.capacite:float = float(configuration["capacite"])
        self.puissance_max:float = float(configuration["puissance"])
        self.temperature_max:float = float(configuration["temperature_max"])
        # TODO Récupérer en BdD la dernière consigne ajustée
        self.temperature_jour:float = float(configuration["temperature_jour"])
        self.temperature_min:float = float(configuration["temperature_min"])
        self.periode_suivi:int = int(configuration["periode_suivi"])
        self.marge_activation:float = float(configuration["marge_activation"])
        self.priorite = int(configuration["priorite"])

    def estimer_demande(self, datation:int) -> None:
        self.demande_energie = (self.temperature_jour-self.temperature_eau) * self.capacite * EnergieParDegreLitre
        # Demander le rafraichissement de l'état
        if datation % self.periode_suivi == 0:
            self.semaphore.acquire()
            action = Equipement.Action('suivi', datation)
            self.queue.put(action)
            self.semaphore.release()

    def reserver_energie(self, energies:List[Energie], solaire_pur:bool) -> None:
        demande = (self.temperature_jour-self.temperature_eau) * self.capacite * EnergieParDegreLitre
        tranche_energie = self.puissance_max / QuartHeureParHeure
        for energie in energies:
            energie_estimee:float = energie.solaire
            if not solaire_pur:
                energie_estimee += energie.heures_creuses
            if energie_estimee-energie.planifiee > tranche_energie and demande > 0.0:
                energie.planifiee += tranche_energie
                demande -= tranche_energie

    def reduire_puissance(self, puissance_disponible: float, mode_energie:ModeEnergie) -> float:
        puissance_liberee = super().reduire_puissance(puissance_disponible, mode_energie)
        try:
            self.semaphore.acquire()
            if (puissance_liberee > 0.0 or mode_energie == ModeEnergie.Minimal) and self.temperature_consigne >= self.temperature_jour:
                action = Equipement.Action('temperature_consigne',self.temperature_min)
                self.queue.put(action)
            else:
                puissance_liberee = 0.0
        except Exception as e:
            logger.error(f"{__class__}.{__name__} : {e}")
        finally:
            self.semaphore.release()
        return puissance_liberee

    def augmenter_puissance(self, puissance_disponible: float, mode_energie:ModeEnergie) -> float:
        puissance_reservable = super().augmenter_puissance(puissance_disponible, mode_energie)
        try:
            self.semaphore.acquire()
            if puissance_reservable > 0.0 and self.temperature_consigne < self.temperature_jour:
                action = Equipement.Action('temperature_consigne',self.temperature_jour)
                self.queue.put(action)
        except Exception as e:
            logger.error(f"{__class__}.{__name__} : {e}")
        finally:
            self.semaphore.release()
        return puissance_reservable

    def run(self) -> None:
        logger.info("Lancement de la tache de l'equipement Ariston")
        self.equipt = ariston.hello(self.username,self.password,self.gateway,language_tag='fr-FR')
        # Recuperer la dernière consigne appliquée
        maintenant = dt.now(timezone.utc)
        date_min_consigne = maintenant.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=1)
        derniere_consigne = self.stockage.obtenir_temperature_consigne(date_min_consigne.timestamp())
        logger.info(f"{__class__.__name__} : récupération consigne: {derniere_consigne}°C")
        if derniere_consigne:
            self.temperature_jour = derniere_consigne
        datation = int(maintenant.timestamp()) // self.periode_suivi * self.periode_suivi
        # Initier le suivi du chauffe-eau
        self.estimer_demande(datation)
        while not self.arret.is_set():
            try:
                action:Equipement.Action = self.queue.get()
                self.semaphore.acquire()
                match action.commande:
                    case 'temperature_consigne':
                        logger.info(f"{__class__.__name__} : consigne température = {action.valeur}°C")
                        self.equipt.api.set_evo_temperature(self.gateway,round(float(action.valeur), 0))
                    case 'mode':
                        logger.info(f"{__class__.__name__} : mode = {action.valeur}")
                        if not self.equipt.water_heater_mode_value == LuxPlantMode.BOOST:
                            self.equipt.api.set_evo_mode(self.gateway,action.valeur)
                    case 'suivi':
                        datation = int(action.valeur)
                self.equipt.update_state()
                self.temperature_eau = copy.deepcopy(self.equipt.water_heater_current_temperature)
                en_fonctionnement = copy.deepcopy(self.equipt.is_heating)
                self.temperature_consigne = copy.deepcopy(self.equipt.water_heater_target_temperature)
                if not en_fonctionnement == self.en_fonctionnement:
                    self.en_fonctionnement = en_fonctionnement
                    logger.info(f"{__class__.__name__} : en fonction = {self.en_fonctionnement}, température = {self.temperature_eau}°C")
                if self.en_fonctionnement:
                    self.puissance_consommee = self.puissance_max
                else:
                    self.puissance_consommee = 0.0
                # Diffuser l'état du chauffe-eau
                chauffe_eau = ChauffeEau(datation, self.temperature_consigne, self.temperature_eau, self.en_fonctionnement)
                for client in self.clients:
                    client.queue.put(chauffe_eau)
                if datation % SecondesParJour == 0:
                    # Ajuster la consigne de temperature à la demande une fois par jour
                    temperature_min = self.stockage.obtenir_temperature_eau_min()
                    if temperature_min:
                        if temperature_min > self.temperature_min + PrecisionTemperatureChauffeEau:
                            self.temperature_jour -= 1.0
                        elif temperature_min < self.temperature_min:
                            self.temperature_jour += 1.0
                        logger.info(f"Chauffe eau - temperature min moyenne : {temperature_min}°C -> consigne : {self.temperature_jour}°C")
                    # Limiter à 7 jours l'analyse de la demande
                    # TODO paramétrer la plage d'analyse
                    anciennete = dt.fromtimestamp(datation) - timedelta(days=7)
                    self.stockage.tronquer_chauffe_eau(anciennete.timestamp())
            except Exception as e:
                logger.error(f"Equipement Ariston : {e}")
            finally:
                self.semaphore.release()
        logger.info("Equipement Ariston arrêté")


class Repartiteur(TacheFile):
    def __init__(self, stockage:Stockage):
        super().__init__(0)
        self.stockage = stockage
        self.nb_panneaux = 0.0
        self.surface_panneau = 0.0
        self.rendement_panneau = 0.0
        self.puissance_crete = 0.0
        self.rendement_surface = 0.0
        self.puissance_onduleur = 0.0
        self.puissance_abonnement = 0.0
        self.heures_creuses = []
        self.liste_equipements = ""
        self.equipements = []
        self.puissance_installee:float = 0.0
        self.irradiance_moyenne :float = 0.0
        self.periodes_energie:List[PeriodeEnergie] = [PeriodeEnergie(0,SecondesParJour, ModeEnergie.HeureCreuseEtSolaire)]
        self.mode_courant:ModeEnergie = ModeEnergie.Indefini
        self.semaphore = Semaphore()
        self.puissance_consommee = 0.0
        self.puissances_instantanees:Dict[str,float] = {}

    def configurer(self, configuration:Dict[str,str]) -> None:
        logger.info("Configuration du répartiteur")
        for cle in ["nb_panneaux","surface_panneau","rendement_panneau","puissance_crete","abonnement","heures_creuses","equipements"]:
            if not cle in configuration:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for entree,valeur in configuration.items():
            match entree:
                case "nb_panneaux":
                    self.nb_panneaux = int(valeur)
                case "surface_panneau":
                    self.surface_panneau = float(valeur)
                case "rendement_panneau":
                    self.rendement_panneau = float(valeur)
                case "puissance_crete":
                    self.puissance_crete = float(valeur)
                case "abonnement":
                    self.puissance_abonnement = float(valeur)
                case "heures_creuses":
                    self.heures_creuses:List[List[int]] = []
                    heures_creuses = ast.literal_eval(valeur)
                    for periode_str in heures_creuses:
                        periode:List[int] = []
                        for horaire_str in periode_str:
                            horaire = time.strptime(horaire_str, "%H:%M")
                            periode.append(horaire.tm_hour * SecondesParHeure + horaire.tm_min * SecondesParMinute)
                        self.heures_creuses.append(periode)
                case "equipements":
                    self.liste_equipements = valeur
        self.rendement_surface = self.nb_panneaux * self.surface_panneau * self.rendement_panneau

    def ajouter_onduleur(self, configuration:Dict[str,str]) -> None:
        for cle in ["puissance"]:
            if not cle in configuration:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for entree,valeur in configuration.items():
            match entree:
                case "puissance":
                    self.puissance_onduleur = float(valeur)

    def ajouter_equipements(self,configuration:Dict[str,Dict[str,str]],clients:List[TacheFile]) -> None:
        # Liste des équipements pilotés
        equipements = []
        for nom_equipement in ast.literal_eval(self.liste_equipements):
            equipement = None
            match nom_equipement:
                case 'consommation de fond':
                    equipement = ConsommationDeFond(nom_equipement)
                case 'ariston':
                    equipement = EquipementAriston(nom_equipement, self.stockage)
                case _:
                    logger.fatal(f"{__class__.__name__} - équipement non implémenté : {nom_equipement}")
                    break
            if equipement:
                equipement.configurer(configuration[nom_equipement])
                equipement.abonner(clients)
                equipements.append(equipement)
        self.equipements = sorted(equipements, key=attrgetter('priorite'))

    def lire_puissances_installees(self) -> Dict[str, float]:
        puissances = {}
        puissances['abonnement'] = self.puissance_abonnement
        puissances['onduleur'] = self.puissance_onduleur
        for equipement in self.equipements:
            puissances[equipement.nom] = equipement.puissance_max
        return puissances

    def lancer(self) -> None:
        logger.info("Lancement du répartiteur")
        for equipement in self.equipements:
            self.puissance_installee += equipement.puissance_max
            equipement.start()
        self.start()

    def arreter(self) -> None:
        super().arreter()
        for equipement in self.equipements:
            equipement.arreter()
            equipement.join(1)

    def run(self) -> None:
        logger.info("Lancement de la tache du répartiteur")
        while not self.arret.is_set():
            try:
                donnees = self.queue.get()
                self.semaphore.acquire()
                match type(donnees).__name__:
                    case Puissances.__name__:
                        self.repartir(donnees)
                    case list.__name__:
                        # Planifier l'utilisation de l'énergie entre le lever et le coucher du soleil
                        previsions:List[Prevision] = copy.deepcopy(donnees)
                        if len(previsions) > DureePrevisionPassee:
                            energies = self.estimer_production(previsions)
                            if len(energies) > 0:
                                self.planifier(energies)
            except Exception as e:
                logger.error(f"Tache Répartiteur : {e}")
            finally:
                self.semaphore.release()
        logger.info("Tache répartiteur arrêtée")

    def evaluer_disponibilite(self, puissance:Puissances) -> float:
        # La puissance disponible est négative en cas de surconsommation par rapport à la planification
        puissance_disponible:float = 0.0
        if puissance.compteur > self.puissance_abonnement:
            puissance_disponible = self.puissance_abonnement - puissance.compteur
        else:
            mode_energie:ModeEnergie = ModeEnergie.Minimal
            for periode_energie in self.periodes_energie:
                if periode_energie.debut <= puissance.datation % SecondesParJour < periode_energie.fin:
                    mode_energie = periode_energie.mode_energie
                    break
            match mode_energie:
                case ModeEnergie.SolaireSeul:
                    # En solaire pur les équipements ne doivent pas puisser sur le reseau
                    puissance_disponible = -puissance.compteur
                case ModeEnergie.SolaireMajoritaire:
                    puissance_disponible = puissance.onduleur - puissance.compteur
                case ModeEnergie.HeureCreuseEtSolaire:
                    if puissance.compteur > 0.0:
                        puissance_disponible = self.puissance_abonnement - puissance.compteur
                    else:
                        puissance_disponible = self.puissance_abonnement + puissance.onduleur + puissance.compteur
                case ModeEnergie.HeureCreuseMajoritaire:
                    puissance_disponible = self.puissance_abonnement - puissance.compteur
                case ModeEnergie.Minimal:
                    puissance_disponible = 0.0
            if not self.mode_courant == mode_energie:
                self.mode_courant = mode_energie
                logger.info(f"Mode énergie : {mode_energie}, puissances compteur : {puissance.compteur} / onduleur : {puissance.onduleur}" )
        return puissance_disponible

    def repartir(self, puissance:Puissances) -> None:
        # Déterminer la puissance consommée instantannée
        logger.debug(f"Repartir : {puissance}")
        self.puissances_instantanees = asdict(puissance)
        self.puissance_consommee = 0.0
        for equipement in self.equipements:
            self.puissance_consommee += equipement.puissance_consommee
            equipement.estimer_demande(puissance.datation)
        # Déterminer si la puissance consommée dépasse la puissance planifiée
        puissance_disponible = self.evaluer_disponibilite(puissance)
        # Reduire la puissance des équipements les moins prioritaires
        for equipement in sorted(self.equipements, key=attrgetter('priorite'), reverse=True):
            puissance_disponible += equipement.reduire_puissance(puissance_disponible, self.mode_courant)
        # Augmenter la puissance des équipements les plus prioritaires
        for equipement in self.equipements:
            puissance_disponible -= equipement.augmenter_puissance(puissance_disponible, self.mode_courant)
            self.puissances_instantanees[equipement.nom] = equipement.puissance_consommee

    def estimer_production(self, previsions:List[Prevision]) -> List[Energie]:
        """
        Estime la production d'énergie à partir des prévisions météo et de la configuration de l'installation

        :param previsions: Liste des previsions météo par 1/4 h (pour le quart d'heure précédant)
        :returns: Liste de l'énergie solaire estimée par 1/4 h et de l'énergie disponible par abonnement
        """
        energies = {}
        logger.debug(f"Estimer production: {previsions}")
        maintenant = dt.now(timezone.utc).timestamp()
        # Calculer l'irradiance moyenne sur les prévisions futures
        irradiance_moyenne = 0.0
        duree_prevision = (len(previsions) - DureePrevisionPassee) / QuartHeureParHeure
        for index in range(DureePrevisionPassee, len(previsions)):
            irradiance_moyenne += previsions[index].irradiance
        irradiance_moyenne /= (len(previsions) - DureePrevisionPassee)
        logger.info(f"Energie estimée sur {duree_prevision}h : {round(irradiance_moyenne * self.rendement_surface * duree_prevision)} Wh")
        # Mémoriser la prévision moyenne d'irradiance en début de journée
        if duree_prevision == HeuresParJour:
            self.irradiance_moyenne = irradiance_moyenne

        # Estimer la production au lancement, puis en journée
        if (previsions[DureePrevisionPassee].jour or self.mode_courant == ModeEnergie.Indefini) and irradiance_moyenne > self.irradiance_moyenne /2:
            for prevision in previsions:
                # Ignorer les prévisions passées
                if prevision.datation >= maintenant - SecondesParQuartHeure:
                    # Plafonner la puissance solaire avec la puissance de l'onduleur
                    puissance = prevision.irradiance * self.rendement_surface
                    if puissance > self.puissance_onduleur:
                        puissance = self.puissance_onduleur
                    # Recaler les previsions début d'interval (elles sont calculées en fin d'interval)
                    datation = (prevision.datation - SecondesParQuartHeure) % SecondesParJour
                    # Tronquer la date des prévisions, convertir la puissance en energie par période
                    energie = Energie(datation, puissance / QuartHeureParHeure, 0.0, 0.0)
                    energies[energie.heure] = energie

            tranche_heure_creuse = self.puissance_abonnement / QuartHeureParHeure
            minuit = dt.now().replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=tz.tzlocal())
            for periode in self.heures_creuses:
                for heure_creuse in range(periode[0], periode[1], SecondesParQuartHeure):
                    # Convertir les heures creuses en UTC
                    heure_creuse_locale = minuit + timedelta(seconds=heure_creuse)
                    heure_creuse_utc = heure_creuse_locale.astimezone(tz.tzutc())
                    horaire_utc = heure_creuse_utc.timestamp() % SecondesParJour
                    # Aligner les periodes heures creuses avec les périodes de prévision
                    horaire_utc = (int(horaire_utc) // SecondesParQuartHeure) * SecondesParQuartHeure
                    if horaire_utc in energies:
                        # Ajouter l'énergie de l'abonnement à l'énergie solaire en periode solaire
                        energies[horaire_utc].heures_creuses = tranche_heure_creuse
                    else:
                        # Ajouter les plages d'heure creuse hors période solaire
                        energies[horaire_utc] = Energie(horaire_utc, 0.0, tranche_heure_creuse, 0.0)
        return sorted(list(energies.values()), key=attrgetter('heure'))

    def planifier(self, energies:List[Energie]) -> None:
        """
        Planifie l'alimentation des équipements pilotés en fonction de la demande des équipements, de la prévision de production et des heures creuses

        Privilégie l'utilisation de la production solaire.
        Combine l'utilisation de la production solaire avec le réseau en cas d'ensoleillement insuffisant
        Privilégie l'utilisation du réseau en heures creuses

        :param energies: prévision de la production solaire par 1/4 heure
        """
        self.periodes_energie = []
        # Prioriser la planification de consommation de la production solaire sur les périodes de faible production
        energies_croissantes = sorted(energies, key=attrgetter('solaire'))
        # Simuler l'utilisation de l'énergie par les equipements
        energie_demandee:float = 0.0
        for equipement in self.equipements:
            equipement.reserver_energie(energies_croissantes, True)
            energie_demandee += equipement.demande_energie
        energie_planifiee:float = sum(energie.planifiee for energie in energies_croissantes)
        # Vérifier si la demande est couverte par la production estimée
        if energie_demandee <= energie_planifiee:
            # Planifier la consommation de l'énergie uniquement sur la production solaire
            self.planifier_periodes(energies, ModeEnergie.SolaireSeul, ModeEnergie.Minimal)
        # Vérifier que la demande est couverte par la production majorée
        elif energie_planifiee * 2 >  energie_demandee:
            # PLanifier la consommation de l'énergie sur production solaire avec débordement sur l'abonnement
            self.planifier_periodes(energies, ModeEnergie.SolaireMajoritaire, ModeEnergie.Minimal)
        else:
            # Re-simuler l'utilisation de l'énergie par les équipements
            for energie in energies_croissantes:
                energie.planifiee = 0.0
            for equipement in self.equipements:
                equipement.reserver_energie(energies_croissantes, False)
            # Vérifier que la demande est couverte avec l'apport des heures creuses
            energie_planifiee = sum(energie.planifiee for energie in energies_croissantes)
            if energie_planifiee > energie_demandee:
                # Planifier la consommation d'énergie uniquement en solaire et en heures creuses
                self.planifier_periodes(energies, ModeEnergie.HeureCreuseEtSolaire, ModeEnergie.Minimal)
            else:
                # PLanifier la consommation de l'énergie majoritairement en solaire et heures creuses
                self.planifier_periodes(energies, ModeEnergie.HeureCreuseEtSolaire, ModeEnergie.HeureCreuseMajoritaire)
        logger.debug(f"Periodes energie : {self.periodes_energie}")

    def planifier_periodes(self, energies:List[Energie], mode_normal:ModeEnergie, mode_reduit:ModeEnergie) -> None:
        """
        Définit les périodes de la planification en fonction des modes définis par l'évaluation de la demande
        :param energies: Liste des énergies évaluées d'après les prévisions d'irradiance et de l'évaluation de la demande
        :param mode_normal: Mode d'énergie normal déduit de l'évaluation de la demande
        :param mode_reduit: Mode d'énergie réduite déduit de l'évaluation de la demande
        """
        debut_periode = energies[0].heure
        production_solaire: bool = (energies[0].solaire > 0.0)
        heure_creuse:bool = (energies[0].heures_creuses > 0.0)
        mode_periode:ModeEnergie = ModeEnergie.Indefini
        self.periodes_energie.clear()
        for energie in energies:
            # Définir les périodes sur les changements planifiés
            if (energie.solaire > 0.0) != production_solaire or (energie.heures_creuses > 0.0) != heure_creuse:
                # Définir le mode d'énergie de la période
                mode_periode = self.definir_mode_periode(heure_creuse, production_solaire, mode_normal, mode_reduit)
                self.periodes_energie.append(PeriodeEnergie(debut_periode, energie.heure, mode_periode))
                debut_periode = energie.heure
                production_solaire = (energie.solaire > 0.0)
                heure_creuse = (energie.heures_creuses > 0.0)
        mode_periode = self.definir_mode_periode(heure_creuse, production_solaire, mode_normal, mode_reduit)
        self.periodes_energie.append(PeriodeEnergie(debut_periode, energie.heure, mode_periode))
        minuit = dt.now().replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=tz.tzlocal())
        bornes_utc:List[int] = []
        for plage in self.heures_creuses:
            for heure_creuse in plage:
                # Convertir les heures creuses en UTC
                heure_creuse_locale = minuit + timedelta(seconds=heure_creuse)
                heure_creuse_utc = heure_creuse_locale.astimezone(tz.tzutc())
                borne_utc:int = heure_creuse_utc.timestamp() % SecondesParJour
                bornes_utc.append(borne_utc)
        bornes_utc = sorted(bornes_utc)
        # Caler les periodes sur les plages d'heures creuses
        i = 0
        for borne_utc in bornes_utc:
            # Rechercher les bornes proches entre les périodes d'heures creuses et les périodes d'énergie
            while (i < len(self.periodes_energie)
                   and borne_utc // SecondesParQuartHeure != self.periodes_energie[i].debut // SecondesParQuartHeure):
                i += 1
            # Recaler la fin de la période adjacente précédente
            if i > 0 and borne_utc // SecondesParQuartHeure == self.periodes_energie[i-1].fin // SecondesParQuartHeure:
                self.periodes_energie[i-1].fin = borne_utc
            # Recaler le début de la période
            if (i < len(self.periodes_energie)
                    and borne_utc // SecondesParQuartHeure == self.periodes_energie[i].debut // SecondesParQuartHeure):
                self.periodes_energie[i].debut = borne_utc
        # Recaler la fin de la dernière période
        if (i < len(self.periodes_energie)
                and borne_utc // SecondesParQuartHeure == self.periodes_energie[i].fin // SecondesParQuartHeure):
            self.periodes_energie[i].fin = borne_utc

    def definir_mode_periode(self, heure_creuse:bool, production_solaire:bool, mode_normal:ModeEnergie, mode_reduit:ModeEnergie) -> ModeEnergie:
        """
        Factorise la définition du mode d'énergie en fonction du contexte de la période

        :param heure_creuse: la période est en heures creuses
        :param production_solaire: la période est en production solaire
        :param mode_normal: Mode normal de la planification
        :param mode_reduit: Mode reduit de la planification
        :return: le mode défini pour la période
        """
        mode_periode:ModeEnergie = ModeEnergie.Indefini
        if not heure_creuse and not production_solaire:
            mode_periode = mode_reduit
        elif heure_creuse and not production_solaire:
            match mode_normal:
                case ModeEnergie.Minimal:
                    mode_periode = mode_reduit
                case ModeEnergie.HeureCreuseMajoritaire:
                    mode_periode = mode_normal
                case ModeEnergie.HeureCreuseEtSolaire:
                    mode_periode = mode_normal
                case ModeEnergie.SolaireMajoritaire:
                    mode_periode = mode_reduit
                case ModeEnergie.SolaireSeul:
                    mode_periode = mode_reduit
        elif production_solaire:
            mode_periode = mode_normal
        return mode_periode


class SuiviPuissance(TacheFile):
    """
    Regroupe les relevés de puissnce du compteur et de l'onduleur par période, puis les diffuse
    """
    def __init__(self):
        super().__init__(2)
        self.periode_suivi = 0
        self.semaphore = Semaphore()
        self.puissance = Puissances()
        self.complet:bool = False

    def run(self) -> None:
        """
        Regroupe les relevés de puissance indépendamment de leur ordre de réception
        """
        logger.info("Lancement de la tache de suivi de la puissance")
        while not self.arret.is_set():
            try:
                donnee = self.queue.get()
                if donnee.datation % self.periode_suivi == 0:
                    self.semaphore.acquire()
                    # Filtrage de l'origine de la donnée
                    match type(donnee).__name__:
                        case ReleveCompteur.__name__:
                            releve:ReleveCompteur = donnee
                            logger.debug(f"{__class__.__name__} - {releve}")
                            if releve.datation == self.puissance.datation:
                                # Completer le regroupment avec le relevé du compteur
                                self.puissance.compteur = releve.puissance
                                self.complet = True
                            else:
                                # Initier le regroupement de la période
                                self.puissance = Puissances(releve.datation, 0.0, releve.puissance)
                                self.complet = False
                        case ReleveOnduleur.__name__:
                            releve:ReleveOnduleur = donnee
                            logger.debug(f"{__class__.__name__} - {releve}")
                            if releve.datation == self.puissance.datation:
                                # Compléter le regroupement avec le relevé de l'onduleur
                                self.puissance.onduleur = releve.puissance
                                self.complet = True
                            else:
                                # Initier le regroupement de la période
                                self.puissance = Puissances(releve.datation, releve.puissance, 0.0)
                                self.complet = False
                    if self.complet:
                        # Diffuser les puissances relevées
                        for client in self.clients:
                            client.queue.put(self.puissance)
                    self.semaphore.release()
            except Exception as e:
                logger.error(f"Tache puissance : {e}")
        logger.info("Tache puissance arrêtée")


class SuiviEnergie(TacheFile):
    """
    Regroupe les relevés d'énergie du compteur et de l'onduleur par période, puis les diffuse
    """
    def __init__(self):
        super().__init__(2)
        self.periode_suivi = 0
        self.semaphore = Semaphore()
        self.cumul = Cumuls()
        self.complet:bool = False

    def run(self) -> None:
        """
        Regroupe les relevés d'énergie indépendamment de leur ordre de réception
        """
        logger.info("Lancement de la tache de suivi de l'energie")
        while not self.arret.is_set():
            try:
                donnee = self.queue.get()
                if donnee.datation % self.periode_suivi == 0:
                    self.semaphore.acquire()
                    # Filtrage de l'origine de la donnée
                    match type(donnee).__name__:
                        case ReleveCompteur.__name__:
                            releve:ReleveCompteur = donnee
                            logger.debug(f"{__class__.__name__} - {releve}")
                            if releve.datation == self.cumul.datation:
                                # Compléter les cumuls avec le compteur
                                self.cumul.consommee = releve.cumul_consomme
                                self.cumul.injectee = releve.cumul_injecte
                                self.complet = True
                            else:
                                # Initier le cumul de la période
                                self.cumul = Cumuls(releve.datation, 0.0, releve.cumul_consomme, releve.cumul_injecte)
                                self.complet = False
                        case ReleveOnduleur.__name__:
                            releve:ReleveOnduleur = donnee
                            logger.debug(f"{__class__.__name__} - {releve}")
                            if releve.datation == self.cumul.datation:
                                # Compléter les cumuls avec l'onduleur
                                self.cumul.produite = releve.cumul_energie
                                self.complet = True
                            else:
                                # Initier le cumul de la période
                                self.cumul = Cumuls(releve.datation, releve.cumul_energie, 0.0, 0.0)
                                self.complet = False
                    if self.complet:
                        # Diffuser les cumuls d'énergie
                        for client in self.clients:
                            client.queue.put(self.cumul)
                    self.semaphore.release()
            except Exception as e:
                logger.error(f"Tache de suivi de l'énergie : {e}")
        logger.info("Tache énergie arrêtée")

"""
Construit, configure, lance et arrête l'application de supervision de l'installation photovoltaïque.

Etablit les relations entre les tâches de l'application.
Lance les tâches dans l'ordre de leurs dépendances.
Arrête les tâches progressivement, puis sauvegarde de la base
"""

configuration = Configuration()
onduleur = SuiviOnduleur()
compteur = SuiviCompteur()
suivi_meteo = SuiviMeteo()
stockage = Stockage()
suivi_puissance = SuiviPuissance()
suivi_energie = SuiviEnergie()
repartiteur = Repartiteur(stockage)

rest = FastAPI(root_path='/suivi_solaire')

def lancer() -> None:
    """
    Configure puis lance les tâches dans l'ordre de leurs dépendances.
    """
    logger.info("Démarrage de l'application solaire avec TCP/SunSpec...")
    onduleur.configurer(configuration["onduleur"])
    compteur.configurer(configuration["compteur"])
    suivi_meteo.configurer(configuration["meteo"])
    stockage.configurer(configuration["stockage"])
    suivi_puissance.periode_suivi = onduleur.periode
    suivi_energie.periode_suivi = suivi_meteo.periode
    repartiteur.configurer(configuration["installation"])
    onduleur.abonner([suivi_puissance, suivi_energie])
    compteur.abonner([suivi_puissance, suivi_energie])
    suivi_meteo.abonner([repartiteur, stockage])
    suivi_meteo.definir_installation(configuration["installation"])
    suivi_puissance.abonner([repartiteur, stockage])
    suivi_energie.abonner([stockage])
    repartiteur.abonner([stockage])
    repartiteur.ajouter_onduleur(configuration["onduleur"])
    repartiteur.ajouter_equipements(configuration,[stockage])
    stockage.charger_sauvegarde()
    stockage.creer_table_meteo()
    stockage.creer_table_onduleur()
    stockage.creer_table_puissance()
    stockage.creer_table_chauffe_eau()
    stockage.creer_table_ecart()
    stockage.start()
    repartiteur.lancer()
    suivi_puissance.start()
    suivi_energie.start()
    suivi_meteo.start()
    compteur.start()
    onduleur.start()

def arreter():
    """
    Arrête successivement les taches de l'application dans le respect de leurs dépendances.
    Gère la sauvegarde avant l'arrêt complet
    """
    logger.info("Arrêt du compteur")
    compteur.arreter()
    compteur.join(1)
    logger.info("Arrêt de l'onduleur")
    onduleur.arreter()
    onduleur.join(1)
    logger.info("Arrêt du suivi de la meteo")
    suivi_meteo.arreter()
    suivi_meteo.join(1)
    logger.info("Arrêt du suivi de l'énergie")
    suivi_energie.arreter()
    suivi_energie.join(1)
    logger.info("Arrêt du suivi de la puissance")
    suivi_puissance.arreter()
    suivi_puissance.join(1)
    logger.info("Arrêt du répartiteur")
    repartiteur.arreter()
    repartiteur.join(1)
    logger.info("Arrêt du stockage")
    stockage.arreter()
    stockage.join(1)
    logger.info("Sauvegarde de la BdD")
    stockage.sauvegarder()
    logger.info("Ordonnanceur arrêtée")

@rest.get("/")
def accueillir() -> str:
    return "Suivi solaire"

@rest.get("/puissance/installee/toutes")
def lire_puissances_installees() -> Dict[str, float]:
    return repartiteur.lire_puissances_installees()

@rest.get("/puissance/instantanee/toutes")
def lire_puissances_instantanees() -> Dict[str, float]:
    return repartiteur.puissances_instantanees

if __name__ == "__main__":
    # Définir le répertoire de travail
    abspath = os.path.abspath(__file__)
    dname = os.path.dirname(abspath)
    os.chdir(dname)

    # Charger la configuration
    configuration.charger()
    logging.basicConfig(
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            TimedRotatingFileHandler(
                configuration["journal"]["chemin"],
                when='midnight',
                utc=True,
                backupCount=7)
        ],
        level=configuration["journal"]["niveau"]
    )
    logger = logging.getLogger(__name__)
    # Lancer l'application
    lancer()
    # Attendre une demande d'arrêt
    uvicorn.run(rest, host='0.0.0.0', port=7890)
    # Arrêter en fermant les ressources
    arreter()
    logger.info("Application solaire arrêtée")
    sys.exit(0)