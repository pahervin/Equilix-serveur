import asyncio
import logging

from _queue import Empty
from enum import Enum
from math import floor
from queue import Full
from threading import Semaphore
from typing import Dict, Any, List

from wattpilot_api import CarStatus, LoadMode, Wattpilot, AuthenticationError, ConnectionError as WpConnectionError, \
    CommandError

from constantes import WattsParKiloWatt
from energie import ModeEnergie, Energie
from equipement import EquipementMultiNiveaux, Equipement

logger = logging.getLogger(__name__)

class EtatCable(Enum):
    Indefini = None
    Inconnu = 0
    Deverrouille = 1
    EchecDeverrouillage = 2
    Verrouille = 3
    EchecVerrouillage = 4
    HorsTension = 5

    def __str__(self):
        match self.value:
            case None | 0:
                return "Inconnu"
            case 1:
                return "Déverrouillé"
            case 2:
                return "Echec du déverrouillage"
            case 3:
                return "Verrouillé"
            case 4:
                return "Echec du verrouiilage"
            case 5:
                return "Hors tension"


class EquipementWattpilotFlex(EquipementMultiNiveaux):
    CourantMax = 32
    _singleton = None
    # Fonction de désabonnement à la 'callback' de Wattpilot
    _liberer = None

    def ___new___(cls):
        if cls._singleton is None:
            cls._singleton = super().___new___(cls)
        return cls._singleton

    def __init__(self):
        super().__init__(4)
        self.semaphore = Semaphore()
        self.adresse_ip:str = ""
        self.password:str = ""
        self.courant_min:int = 0
        self.courant_max:int = 0
        self.priorite = 0
        self._boucle = None
        self.etat_cable:EtatCable = EtatCable.Inconnu
        self.etat_charge:CarStatus = CarStatus.NO_CAR
        self.mode:LoadMode = LoadMode.DEFAULT
        self.courant:int = 0
        self.equipement = None

    def configurer(self, configurations:Dict[str,Dict[str,str]]) -> None:
        logger.info(f"Configuration de l'équipement Wattpilot Flex")
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["nom","courant_min", "courant_max","priorite"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur(element, valeur_str)
        self.nom = valeurs["nom"]
        self.priorite = int(valeurs["priorite"])

    def changer_valeur(self, element, valeur_str) -> str:
        message:str = ""
        match element:
            case "nom":
                self.nom = valeur_str
            case "courant_min":
                self.courant_min = int(valeur_str)
                message = self.changer_niveaux_puissance()
            case "courant_max":
                self.courant_max = int(valeur_str)
                message = self.changer_niveaux_puissance()
            case "priorite":
                self.priorite = int(valeur_str)
        return message

    def changer_niveaux_puissance(self) -> str:
        message:str = ""
        if self.courant_min and self.courant_max:
            if self.courant_max >= self.courant_min and self.courant_max <= EquipementWattpilotFlex.CourantMax:
                self.niveaux_puissance = [courant * TensionSecteur for courant in range (self.courant_min, self.courant_max + 1)]
                self.puissance_max = max(self.niveaux_puissance)
            else:
                message = f"le courant_max doit être compris entre {self.courant_min} et {EquipementWattpilotFlex.CourantMax} A"
        return message

    def acceder(self, acces:Dict[str,Any]) -> None:
        logger.info(f"Accès à l'équipement Wattpilot Flex")
        for cle in ["adresse_ip","password"]:
            if not cle in acces:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        self.adresse_ip = acces["adresse_ip"]
        self.password = acces["password"]
        self.equipement = Wattpilot(self.adresse_ip, self.password)

    def estimer_demande(self, datation:int) -> float:
        self.semaphore.acquire()
        demande:float = 0.0
        if self.equipement.car_connected and self.equipement.car_state in (CarStatus.READY, CarStatus.CHARGING):
            demande = self.puissance_max*0
        self.semaphore.release()
        return demande

    def verifier_consommation(self, puissance: float, datation:int) -> float:
        self.semaphore.acquire()
        if self.equipement.connected:
            # Maintenir la connexion hors charge
            try:
                self.queue.put(Equipement.Action("ct", "Délesteur"))
            except Full as erreur:
                logger.exception(f"Wattpilot Flex - la file de l'équipement est pleine - {erreur}")
            # Mettre jour les infos de l'équipement
            self.courant = self.equipement.current
            if self.equipement.car_connected:
                self.etat_charge = CarStatus(self.equipement.car_connected)
            self.en_fonctionnement = (self.etat_charge == CarStatus.CHARGING)
            self.puissance_utilisee = self.equipement.power * WattsParKiloWatt
            if self.equipement.mode:
                self.mode = LoadMode(self.equipement.mode)
        self.semaphore.release()
        return puissance - self.puissance_utilisee

    def reduire_puissance(self, puissance_disponible: float, datation, mode_energie: ModeEnergie) -> float:
        # Libérer toute la puissance pour l'arbitrage de réduction de puissance
        puissance_liberee = self.puissance_reservee
        self.puissance_reservee = 0.0
        return puissance_liberee

    def augmenter_puissance(self, puissance_disponible: float, datation, mode_energie: ModeEnergie) -> float:
        puissance_reservable:float = 0.0
        self.semaphore.acquire()
        if self.mode != LoadMode.NEXTTRIP:
            # Définir le mode de charge en fonction du mode d'énergie
            try:
                match mode_energie:
                    case ModeEnergie.HeureCreuseMajoritaire | ModeEnergie.HeureCreuseEtSolaire:
                        # Basculer en mode Standard lorsque la puissance dépasse le seuil de fonctionnement
                        if self.mode != LoadMode.DEFAULT and puissance_disponible > min(self.niveaux_puissance):
                            self.queue.put(Equipement.Action("mode", LoadMode.DEFAULT))
                            self.queue.put(Equipement.Action("puissance", min(self.niveaux_puissance)))
                    case ModeEnergie.SolaireSeul | ModeEnergie.SolaireMajoritaire:
                        if self.mode != LoadMode.ECO:
                            # Consommer tout le surplus solaire disponible via le mode ECO de l'équipement
                            self.queue.put(Equipement.Action("mode", LoadMode.ECO))
                            self.queue.put(Equipement.Action("puissance", max(self.niveaux_puissance)))
            except Full as erreur:
                logger.exception(f"Wattpilot Flex - La file de l'équipement est pleine - {erreur}")
        # Réguler la puissance consommée lorsque l'équipement est en mode Standard
        if self.etat_charge == CarStatus.CHARGING and self.mode == LoadMode.DEFAULT:
            puissance_reservable = super().augmenter_puissance(puissance_disponible, datation, mode_energie)
            try:
                if self.puissance_reservee > 0.0:
                    # Appliquer la puissance à l'équipement
                    if self.puissance_reservee != self.courant * TensionSecteur:
                        self.queue.put(Equipement.Action("puissance", self.puissance_reservee))
                else:
                    # Basculer en mode ECO, en cas puissance disponible insuffisante
                    self.queue.put(Equipement.Action("mode", LoadMode.ECO))
            except Full as erreur:
                logger.exception(f"Wattpilot Flex - La file de l'équipement est pleine - {erreur}")
        self.semaphore.release()
        return puissance_reservable

    def reserver_energie(self, energies: List[Energie], solaire_pur:bool) -> None:
        logger.debug(f'Wattpilot Flex - état:{self.etat}')
        self.semaphore.acquire()
        demande = self.demande_energie
        for energie in energies:
            disponible = energie.solaire - energie.planifiee
            if solaire_pur:
                disponible += energie.heures_creuses
            if disponible < 0.0:
                disponible = 0.0
            if demande > disponible:
                energie.planifiee =+ disponible
                demande -= disponible
            else:
                energie.planifiee =+ demande
                demande = 0.0
                break
        self.semaphore.release()

    def sur_changement(propriete, valeur):
        # self.semaphore.acquire()
        if propriete in ('alw','amp','car','err','lck','fbuf_pAcTotal'):
            logger.info(f"Wattpilot - changement - {propriete}={valeur}")
        if EquipementWattpilotFlex._singleton:
            match propriete:
                case 'alw':
                    EquipementWattpilotFlex._singleton.charge_autorisee = bool(valeur)
                case 'amp':
                    EquipementWattpilotFlex._singleton.courant = int(valeur)
                case 'car':
                    EquipementWattpilotFlex._singleton.etat_charge = CarStatus(valeur)
                case 'lck':
                    EquipementWattpilotFlex._singleton.etat_cable = EtatCable(valeur)
                case 'err':
                    EquipementWattpilotFlex._singleton.erreur = valeur
                case 'fbuf_pAcTotal':
                    if valeur:
                        EquipementWattpilotFlex._singleton.puissance_utilisee = float(valeur) * WattsParKiloWatt
                    else:
                        EquipementWattpilotFlex._singleton.puissance_utilisee = 0.0
        # if self.equipement.py.mode:
        #     self.mode = LoadMode(self.equipement.py.mode)
        # self.info = DeviceInfo(self.equipement.py.)
        # self.semaphore.release()

    async def _connecter(self) -> None:
        try:
            if not self.equipement.connected:
                await self.equipement.connect()
        except AuthenticationError as e:
            logger.error(f"Wattpilot Flex - Erreur d'authentification : {e}")
        except WpConnectionError as e:
            logger.error(f"Wattpilot Flex - Erreur de connexion : {e}")
        finally:
            logger.info(f'Equipement Wattpilot Flex - Connecté:{self.equipement.connected}')

    async def _deconnecter(self) -> None:
        if self.equipement:
            await self.equipement.disconnect()
            logger.info(f'Equipement Wattpilot Flex - Connecté:{self.equipement.connected}')

    async def _changer_mode(self, mode:LoadMode) -> None:
        try:
            await self.equipement.set_mode(mode)
        except WpConnectionError as e:
            logger.error(f"Wattpilot Flex - Connecté : {self.equipement.connected}")
        except Exception as e:
            logger.exception(f"Wattpilot Flex - Changer de mode : {e}")

    async def _changer_courant(self, courant:int) -> None:
        try:
            await self.equipement.set_current(courant)
        except WpConnectionError as e:
            logger.error(f"Wattpilot Flex - Connecté : {self.equipement.connected}")
        except Exception as e:
            logger.exception(f"Wattpilot Flex - Changer le courant : {e}")

    async def _changer_propriete(self, nom:str, valeur:Any) -> None:
        try:
            await self.equipement.set_property(nom, valeur)
        except WpConnectionError as e:
            logger.error(f"Wattpilot Flex - Connecté : {self.equipement.connected}")
        except CommandError as e:
            logger.exception(f"Wattpilot Flex - Commande invalide : {e}")
        except Exception as e:
            logger.exception(f"Wattpilot Flex - Commande : {e}")

    def run(self):
        logger.info(f"Lancement de la tache de l'équipement Wattpilot Flex")
        self._boucle = asyncio.new_event_loop()
        asyncio.set_event_loop(self._boucle)
        try:
            self._boucle.run_until_complete(self._connecter())
            EquipementWattpilotFlex._liberer = self.equipement.on_property_change(EquipementWattpilotFlex.sur_changement)
            while not self.arret.is_set():
                try:
                    action = self.queue.get()
                    logger.debug(f"Equipement Wattpiot - commande:{action}")
                    self.semaphore.acquire()
                    match action.commande:
                        case "mode":
                            logger.info(f"{__class__.__name__} - Mode: {action.valeur.name}")
                            self._boucle.run_until_complete(self._changer_mode(action.valeur))
                        case "puissance":
                            courant:int = floor(action.valeur/TensionSecteur)
                            logger.info(f"{__class__.__name__} - Courant max: {courant}")
                            self._boucle.run_until_complete(self._changer_courant(courant))
                        case _:
                            logger.debug(f"{__class__.__name__} - Propriété {action.commande}={action.valeur}")
                            self._boucle.run_until_complete(self._changer_propriete(action.commande, action.valeur))
                except Empty:
                    continue
                except Exception as e:
                    logger.error(f"Equipement Wattpilot Flex - {e}")
                finally:
                    self.semaphore.release()
        except Exception as e:
            logger.info(f"Equipement Wattpilot Flex - tache arrêtée")
        finally:
            self._boucle.run_until_complete(self._changer_mode(LoadMode.ECO))
            self._boucle.run_until_complete(self._deconnecter())
            self._boucle.close()
            EquipementWattpilotFlex._liberer()
            logger.info(f"Equipement Wattpilot Flex - déconnecté")

    def lire_etat(self) -> Dict[str, str]:
        # self.semaphore.acquire()
        self.etat["Courant max"] = f"{self.courant} A"
        self.etat = super().lire_etat()
        match self.etat_charge:
            case CarStatus.NO_CAR:
                self.etat["Etat"] = 'Pas de voiture'
            case CarStatus.READY:
                self.etat["Etat"] = 'Prêt à charger'
            case CarStatus.CHARGING:
                self.etat["Etat"] = 'Charge en cours'
            case CarStatus.COMPLETE:
                self.etat["Etat"] = 'Charge terminée'
        match self.mode:
            case LoadMode.DEFAULT:
                self.etat["Mode"] = 'Standard'
            case LoadMode.ECO:
                self.etat["Mode"] = 'Surplus PV'
            case LoadMode.NEXTTRIP:
                self.etat["Mode"] = 'Trajet'
        # self.semaphore.release()
        if self.equipement and self.equipement.connected:
            return self.etat
        else:
            return {"Connecté":'Non'}


TensionSecteur = 230
