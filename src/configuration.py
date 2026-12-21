from collections import UserDict
from configparser import ConfigParser
from typing import Dict

import yaml


class Configuration(UserDict):
    """Configuration du pilotage des équipements en domotique"""

    def __init__(self,chemin_config):
        super().__init__()
        self.chemin_config = chemin_config

    def charger(self) -> None:
        with open(self.chemin_config,'r',encoding='utf-8') as fichier:
            configurations = yaml.safe_load(fichier.read())
            for categorie,configuration in configurations.items():
                self[categorie] = configuration

    def changer_valeur(self, categorie, element, valeur):
        if self[categorie][element]['type'] == 'number':
            if '.' in valeur:
                self[categorie][element]['valeur'] = float(valeur)
            else:
                self[categorie][element]['valeur'] = int(valeur)
        else:
            self[categorie][element]['valeur'] = valeur
        with open(self.chemin_config,'w',encoding='utf-8') as fichier:
            yaml.safe_dump(self.data, fichier, allow_unicode=True, sort_keys=False)


class Acces(Dict[str,Dict[str,str]]):
    """Configuration du pilotage des équipements en domotique"""
    fichier_config = f"./acces.yml"

    def __init__(self):
        super().__init__()
        self.parser = None

    def charger(self) -> None:
        with open(self.fichier_config,'r',encoding='utf-8') as fichier:
            acces = yaml.safe_load(fichier.read())
            for categorie,configuration in acces.items():
                self[categorie] = configuration
