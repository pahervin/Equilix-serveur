import logging
from dataclasses import dataclass, asdict
from datetime import datetime as dt, timezone
from queue import Full
from threading import Semaphore
from typing import Dict, List

from aiohttp import SocketTimeoutError
from sunspec2.modbus.client import SunSpecModbusClientDeviceTCP
from sunspec2.modbus.modbus import ModbusClientError

from constantes import SecondesParJour
from meteo import DureePrevisionPassee

from tache import SuiviPeriodique, TacheFile

logger = logging.getLogger(__name__)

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
class Cumuls:
    datation:int = 0
    produite:float = 0.0
    prelevee:float = 0.0
    injectee:float = 0.0

    def __sub__(self, autre:Cumuls):
        return Cumuls(self.datation, self.produite - autre.produite, self.prelevee - autre.prelevee, self.injectee - autre.injectee)


@dataclass
class Puissances:
    datation:int = 0
    onduleur:float = 0.0
    compteur:float = 0.0


class SuiviCompteur(SuiviPeriodique):
    """Compteur consultable via ModBus en TCP"""

    def __init__(self):
        super().__init__()
        # Elements de configuration
        self.nom:str = ""
        self.adresse_ip:str = "127.0.0.1"
        self.port:int = 502
        self.modbus_id:int = 1
        self.puissance_max:float = 0.0
        # Attributs de fonctionnement
        self.semaphore = Semaphore()
        self.client_sunspec:SunSpecModbusClientDeviceTCP|None = None
        self.compteur = None
        self.releve:ReleveCompteur = ReleveCompteur()
        self.etat:Dict[str,str] = {}

    def configurer(self, configurations:Dict[str,Dict[str,str]]) -> None:
        logger.debug("Configuration du compteur")
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["nom","puissance","periode_suivi"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur(element, valeur_str)
        logger.info(f"Compteur configuré")

    def acceder(self, acces:Dict[str,str]) -> None:
        logger.debug("Accès au compteur")
        for cle in ["adresse_ip","port_ip","modbus_id"]:
            if not cle in acces:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in acces.items():
            match element:
                case "adresse_ip":
                    self.adresse_ip = valeur_str
                case "port_ip":
                    self.port = int(valeur_str)
                case "modbus_id":
                    self.modbus_id = int(valeur_str)
        self.client_sunspec = SunSpecModbusClientDeviceTCP(self.modbus_id, self.adresse_ip, self.port)
        self.semaphore.acquire()
        self.client_sunspec.scan()
        self.compteur = self.client_sunspec.ac_meter_an_or_ab_float[0]
        self.semaphore.release()
        logger.info(f"Connecté au compteur")

    def changer_valeur(self, element, valeur_str) -> str:
        match element:
            case "nom":
                self.nom = valeur_str
            case "puissance":
                self.puissance_max = float(valeur_str)
                self.etat = {"Puissance installée":f"{round(self.puissance_max)} W"}
            case "periode_suivi":
                self.periode = int(valeur_str)
        return ""

    def run(self) -> None:
        logger.info("Lancement de la tache de suivi du compteur")
        maintenant = dt.now(tz=timezone.utc).timestamp()
        echeance = (maintenant // self.periode) * self.periode
        try:
            while not self.arret.is_set():
                maintenant = dt.now(tz=timezone.utc).timestamp()
                echeance += self.periode
                delai = echeance - maintenant
                logger.debug(f"Compteur - prochaine échéance: {dt.fromtimestamp(echeance).strftime('%Y-%m-%d %H:%M:%S')}")
                self.arret.wait(delai)
                try:
                    if not self.client_sunspec.is_connected():
                        self.client_sunspec.connect()
                    self.semaphore.acquire()
                    self.compteur.read()
                    puissance = self.compteur.W.value
                    cumul_consomme = self.compteur.TotWhImp.value
                    cumul_injecte = self.compteur.TotWhExp.value
                    self.releve = ReleveCompteur(int(echeance), puissance, cumul_consomme, cumul_injecte)
                    for client in self.clients:
                        if client:
                            try:
                                client.queue.put(self.releve)
                            except Full as erreur:
                                logger.exception(f"Compteur - La file du client {client.name} est pleine - {erreur}")
                    logger.debug(f"Compteur - puissance mesurée : {self.releve.puissance}")
                except ModbusClientError as e:
                    logger.error(f"Compteur - Perte de communication - {e}")
                    # Tenter la reconnexion ModBus
                    self.client_sunspec.close()
                except ConnectionError | SocketTimeoutError as e:
                    logger.error(f"Compteur - Perte de connexion - {e}")
                    self.client_sunspec.close()
                except Exception as e:
                    logger.error(f"Lecture de la puissance au compteur : {e}")
                finally:
                    self.semaphore.release()
        except:
            logger.info("Tache compteur arrêtée")

    def lire_puissance_installee(self) -> Dict[str, float]:
        return {self.nom: self.puissance_max, "Injection": self.puissance_max}

    def lire_puissance_instantanee(self) -> Dict[str, float]:
        if self.releve.puissance > 0:
            return {self.nom: self.releve.puissance, "Injection": 0.0}
        else:
            return {self.nom: 0.0, "Injection": -self.releve.puissance}

    def lire_etat(self) -> Dict[str,str]:
        puissance = self.releve.puissance
        if puissance >= 0:
            self.etat["Puissance prélevée"]=f"{round(puissance)} W"
            self.etat["Puissance injectée"]="0 W"
        else:
            self.etat["Puissance prélevée"]="0 W"
            self.etat["Puissance injectée"]=f"{-round(puissance)} W"
        return self.etat


class SuiviOnduleur(SuiviPeriodique):
    """Onduleur pilotable via ModBus en TCP"""

    def __init__(self):
        super().__init__()
        self.nom:str = " "
        self.adresse_ip:str = "127.0.0.1"
        self.port:int = 502
        self.modbus_id:int = 1
        self.puissance_max:float = 0.0
        self.semaphore = Semaphore()
        self.client_sunspec:SunSpecModbusClientDeviceTCP|None = None
        self.capacite = None
        self.configuration = None
        self.status = None
        self.controles = None
        self.onduleur = None
        self.regulateur = None
        self.releve:ReleveOnduleur = ReleveOnduleur()
        self.tension:float = 0.0
        self.etat:Dict[str,str] = {}

    def configurer(self, configurations:Dict[str,Dict[str,str]]) -> None:
        logger.debug("Configuration de l'onduleur")
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["nom","puissance","periode_suivi"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur(element, valeur_str)
        logger.info(f"Onduleur configuré")

    def acceder(self, acces:Dict[str,str]) -> None:
        logger.debug("Accès à l'onduleur")
        for cle in ["adresse_ip","port_ip","modbus_id"]:
            if not cle in acces:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in acces.items():
            match element:
                case "adresse_ip":
                    self.adresse_ip = valeur_str
                case "port_ip":
                    self.port = int(valeur_str)
                case "modbus_id":
                    self.modbus_id = int(valeur_str)
        self.client_sunspec = SunSpecModbusClientDeviceTCP(self.modbus_id, self.adresse_ip, self.port)
        self.semaphore.acquire()
        self.client_sunspec.scan()
        self.capacite = self.client_sunspec.nameplate[0]
        self.configuration = self.client_sunspec.settings[0]
        self.status = self.client_sunspec.status[0]
        self.controles = self.client_sunspec.controls[0]
        self.onduleur = self.client_sunspec.inverter_single_phase_float[0]
        self.regulateur = self.client_sunspec.mppt[0]
        self.capacite.read()
        self.configuration.read()
        self.status.read()
        self.controles.read()
        self.semaphore.release()
        logger.info(f"Connecté à l'onduleur")

    def changer_valeur(self, element, valeur_str) -> str:
        match element:
            case "nom":
                self.nom = valeur_str
            case "puissance":
                self.puissance_max = float(valeur_str)
                self.etat = {"Puissance installée":f"{round(self.puissance_max)} W"}
            case "periode_suivi":
                self.periode = int(valeur_str)
        return ""

    def run(self) -> None:
        logger.info("Lancement de la tache de suivi de l'onduleur")
        maintenant = dt.now(tz=timezone.utc).timestamp()
        echeance = (maintenant // self.periode) * self.periode
        try:
            while not self.arret.is_set():
                maintenant = dt.now(tz=timezone.utc).timestamp()
                echeance += self.periode
                delai = echeance - maintenant
                logger.debug(f"Onduleur - prochaine échéance: {dt.fromtimestamp(echeance).strftime('%Y-%m-%d %H:%M:%S')}")
                self.arret.wait(delai)
                try:
                    if not self.client_sunspec.is_connected():
                        self.client_sunspec.connect()
                    self.semaphore.acquire()
                    self.onduleur.read()
                    puissance =  self.onduleur.W.value
                    cumul = self.onduleur.WH.value
                    self.tension = self.onduleur.PhVphA.value
                    self.releve = ReleveOnduleur(int(echeance), puissance, cumul)
                    for client in self.clients:
                        if client:
                            try:
                                client.queue.put(self.releve)
                            except Full as erreur:
                                logger.exception(f"Onduleur - La file du client {client.name} est pleine - {erreur}")
                    logger.debug(f"Onduleur - puissance produite : {self.releve.puissance}")
                except ModbusClientError as e:
                    logger.error(f"Onduleur - Perte de communication - {e}")
                    # Tenter la reconnexion ModBus
                    self.client_sunspec.close()
                except ConnectionError | SocketTimeoutError as e:
                    logger.error(f"Onduleur - Perte de connexion - {e}")
                    self.client_sunspec.close()
                except Exception as e:
                    logger.error(f"Lecture de la puissance produite : {e}")
                finally:
                    self.semaphore.release()
        except:
            logger.info("Tache onduleur arrêtée")

    def lire_puissance_installee(self) -> Dict[str,float]:
        return {self.nom: self.puissance_max}

    def lire_puissance_instantanee(self) -> Dict[str,float]:
        return {self.nom: self.releve.puissance}

    def lire_etat(self) -> Dict[str,str]:
        self.etat["Puissance produite"] = f"{round(self.releve.puissance)} W"
        self.etat["Tension"] = f"{round(self.tension)} V"
        return self.etat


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
                            try:
                                client.queue.put(self.puissance)
                            except Full as erreur:
                                logger.exception(f"SuiviPuissance - La file du client {client.name} est pleine - {erreur}")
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
        self.cumul_h0 = Cumuls()
        self.cumul = Cumuls()
        self.complet:bool = False
        self.derniers_cumuls:List[Cumuls] = []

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
                                self.cumul.prelevee = releve.cumul_consomme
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
                            try:
                                client.queue.put(self.cumul)
                            except Full as erreur:
                                logger.exception(f"SuiviEnergie - La file du client {client.name} est pleine - {erreur}")
                        # Mémoriser les derniers cumuls
                        self.derniers_cumuls.append(self.cumul)
                        while len(self.derniers_cumuls) > DureePrevisionPassee +1:
                            self.derniers_cumuls.pop(0)
                        # Mémoriser de décompte d'énergie en début de journée
                        if self.cumul.datation % SecondesParJour == 0:
                            self.cumul_0h = self.cumul
                    self.semaphore.release()
            except Exception as e:
                logger.error(f"Tache de suivi de l'énergie : {e}")
        logger.info("Tache énergie arrêtée")

    def lire_energie_jour(self) -> Dict[str, float]:
        self.semaphore.acquire()
        energie = self.cumul - self.cumul_0h
        logger.debug(f"Suivi energie - instantanée : {energie}")
        self.semaphore.release()
        return asdict(energie)

    def lire_dernieres_energies(self) -> List[Cumuls]:
        self.semaphore.acquire()
        cumuls_0 = None
        energies:List[Cumuls] = []
        for cumuls in self.derniers_cumuls:
            if cumuls_0 is None:
                cumuls_0 = cumuls
            else:
                energies.append(cumuls-cumuls_0)
                cumuls_0 = cumuls
        self.semaphore.release()
        return energies
