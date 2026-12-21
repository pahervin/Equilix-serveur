import logging
from abc import abstractmethod
from dataclasses import dataclass
from datetime import datetime as dt, timezone
from typing import Any, Dict, List

from constantes import HeuresParJour, QuartHeureParHeure
from energie import Energie, ModeEnergie

from tache import TacheFile


logger = logging.getLogger(__name__)

class Equipement(TacheFile):

    @dataclass
    class Action:
        commande:str = 'vide'
        valeur:Any = 0.0

    def __init__(self, taille_file: int = 1):
        super().__init__(taille_file)
        self.nom:str = ""
        self.puissance_max:float = 0.0
        self.heure_modif:int = int(dt.now(tz=timezone.utc).timestamp())
        self.priorite:int = 1
        self.marge_activation:float = 0.0
        self.demande_energie:float = 0.0
        self.puissance_utilisee:float = 0.0
        self.en_fonctionnement:bool = False
        self.etat:Dict[str,str] = {}

    @abstractmethod
    def configurer(self, configurations:Dict[str,Any]) -> None:
        pass

    @abstractmethod
    def acceder(self, acces:Dict[str,Any]) -> None:
        pass

    @abstractmethod
    def estimer_demande(self, datation:int) -> float:
        pass

    def verifier_consommation(self, puissance: float, datation:int) -> float:
        """
        Actualise la puissance réellement consommée par un équipement,
        en attendant que l'équipement remonte son état.
        (Utile lorsque la période de mise à jour de l'état est longue)
        :param datation:
        :param puissance: puissance à répartir entre les équipement
        :return: la puissance restant à répartir
        """
        return puissance - self.puissance_utilisee

    @abstractmethod
    def reserver_energie(self, energies: List[Energie], solaire_pur:bool) -> None:
        pass

    @abstractmethod
    def reduire_puissance(self, puissance_disponible: float, datation:int, mode_energie: ModeEnergie) -> float:
        pass

    @abstractmethod
    def augmenter_puissance(self, puissance_disponible: float, datation:int, mode_energie: ModeEnergie) -> float:
        pass

    def lire_etat(self) -> Dict[str, str]:
        self.etat["Puissance utilisée"] = f"{round(self.puissance_utilisee)} W"
        return self.etat


class EquipementToutOuRien(Equipement):

    def __init__(self, taille_file: int = 1):
        super().__init__(taille_file)
        self.puissance_demarrage = 0.0

    def reduire_puissance(self, puissance_disponible: float, datation:int, mode_energie: ModeEnergie) -> float:
        puissance_liberee:float = 0.0
        if puissance_disponible < 0.0 and self.en_fonctionnement:
            puissance_liberee = self.puissance_utilisee
        return puissance_liberee

    def augmenter_puissance(self, puissance_disponible: float, datation:int, mode_energie: ModeEnergie) -> float:
        puissance_reservable:float = 0.0
        if puissance_disponible > self.puissance_demarrage and not self.en_fonctionnement :
            # Affecter la puissance necessaire à l'équipement
            puissance_reservable = self.puissance_max
        return puissance_reservable


class EquipementMultiNiveaux(Equipement):
    """
    Equipement qui a plusieurs puissances de fonctionnement.
    """
    def __init__(self, taille_file: int = 1) -> None:
        super().__init__(taille_file)
        self.niveaux_puissance:List[float] = []
        self.puissance_reservee:float = 0.0

    def reduire_puissance(self, puissance_disponible: float, datation, mode_energie: ModeEnergie) -> float:
        puissance_liberee:float = 0.0
        if puissance_disponible < 0.0 and self.en_fonctionnement:
            for puissance in reversed(self.niveaux_puissance):
                # Rechercher le niveau qui annule la surconsommation
                if puissance < self.puissance_reservee and self.puissance_reservee - puissance > -puissance_disponible:
                    puissance_liberee = self.puissance_reservee - puissance
                    self.puissance_reservee = puissance
                    break
        return puissance_liberee

    def augmenter_puissance(self, puissance_disponible: float, datation, mode_energie: ModeEnergie) -> float:
        puissance_reservable:float = 0.0
        if puissance_disponible > 0.0 :
            # Affecter la puissance necessaire à l'équipement
            for puissance in reversed(self.niveaux_puissance):
                if puissance > self.puissance_reservee and puissance - self.puissance_reservee < puissance_disponible:
                    puissance_reservable = puissance - self.puissance_reservee
                    self.puissance_reservee = puissance
                    break
        return puissance_reservable


class EquipementsNonPilotes(Equipement):

    def __init__(self):
        super().__init__(taille_file=1)

    def configurer(self, configurations:Dict[str,Dict[str,str]]) -> None:
        logger.info("Configuration de la consommation de fond")
        valeurs = {cle: configuration['valeur'] for (cle, configuration) in configurations.items()}
        for cle in ["nom","puissance","priorite"]:
            if not cle in valeurs:
                logger.fatal(f"{__class__.__name__} - clé de configuration manquante : {cle}")
        for element,valeur_str in valeurs.items():
            self.changer_valeur(element, valeur_str)

    def changer_valeur(self, element, valeur_str) -> str:
        match element:
            case "nom":
                self.nom = valeur_str
            case "puissance":
                self.puissance_max = float(valeur_str)
                self.puissance_utilisee = self.puissance_max
                self.demande_energie = self.puissance_max * HeuresParJour
                self.etat["Consommation de fond"] = f"{round(self.puissance_max)} W"
            case "priorite":
                self.priorite = int(valeur_str)
        return ""

    def estimer_demande(self, datation:int|None) -> float:
        return self.demande_energie

    def verifier_consommation(self, puissance: float, datation) -> float:
        """
        La puissance utilisée par les équipements non-pilotés est
        la puissance mesurée réduite de la puissance utilisée par les équipements pilotés
        :param datation:
        :param puissance: puissance estimée non consommée par les équipements pilotés
        :return: l'erreur de répartition de puissance (valeur négative)
        """
        if puissance > 0:
            self.puissance_utilisee = puissance
            puissance = 0.0
        else:
            self.puissance_utilisee = 0.0
        return puissance

    def reserver_energie(self, energies: List[Energie], solaire_pur:bool) -> None:
        tranche_energie = self.puissance_max / QuartHeureParHeure
        for energie in energies:
            energie.planifiee += tranche_energie

    def reduire_puissance(self, puissance_disponible: float, datation:int, mode_energie: ModeEnergie) -> float:
        return 0.0

    def augmenter_puissance(self, puissance_disponible: float, datation:int, mode_energie: ModeEnergie) -> float:
        return self.puissance_max

    def run(self) -> None:
        logger.info("Consommation de fond - Tache éphémère")
        self.estimer_demande(None)

    def lire_etat(self) -> Dict[str, Any]:
        self.etat["Puissance utilisée"] = f"{round(self.puissance_utilisee)} W"
        return self.etat
