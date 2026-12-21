from dataclasses import dataclass
from enum import Enum


class ModeEnergie(Enum):
    Indefini = 0
    Minimal = 1
    HeureCreuseMajoritaire = 2
    HeureCreuseEtSolaire =  3
    SolaireMajoritaire = 4
    SolaireSeul = 5

    def __str__(self):
        match self.value:
            case None | ModeEnergie.Indefini:
                return "Indefini"
            case 1:
                return "Minimal"
            case 2:
                return "Heures creuses majoritaires"
            case 3:
                return "Heures creuses et solaire"
            case 4:
                return "Solaire majoritaire"
            case 5:
                return "Solaire seul"


@dataclass
class Energie:
    heure:int = 0
    solaire:float = 0.0
    heures_creuses:float = 0.0
    planifiee:float = 0.0

    def est_fusionable(self, autre) -> bool:
        return not(((self.solaire > 0.0) ^ (autre.solaire > 0.0)) or ((self.heures_creuses > 0.0) ^ (autre.heures_creuses > 0.0)))

    def definir_mode(self, mode_normal:ModeEnergie, mode_reduit:ModeEnergie) -> ModeEnergie:
        """
        Factorise la définition du mode d'énergie en fonction du contexte de la période

        :param mode_normal: Mode normal de la planification
        :param mode_reduit: Mode reduit de la planification
        :return: le mode défini pour la période
        """
        mode_periode:ModeEnergie = ModeEnergie.Indefini
        if self.heures_creuses == 0.0 and self.solaire == 0.0:
            mode_periode = mode_reduit
        elif self.heures_creuses > 0.0 and self.solaire == 0.0:
            match mode_normal:
                case ModeEnergie.HeureCreuseEtSolaire:
                    mode_periode = ModeEnergie.HeureCreuseMajoritaire
                case _:
                    mode_periode = mode_reduit
        elif self.heures_creuses == 0.0 and self.solaire > 0.0:
            match mode_normal:
                case ModeEnergie.HeureCreuseEtSolaire:
                    mode_periode = ModeEnergie.SolaireSeul
                case _:
                    mode_periode = mode_normal
        else :
            mode_periode = mode_normal
        return mode_periode


@dataclass
class PeriodeEnergie:
    debut:int
    fin:int
    mode_energie: ModeEnergie

    def etendre(self,heure, periode) -> bool:
        if self.fin == heure:
            self.fin += periode
            return True
        else:
            return False

    def aligner(self, borne:int, periode:int) -> int:
        borne_periode = borne // periode * periode
        precedance = 0
        if borne_periode < self.debut:
            precedance = -1
        elif borne_periode > self.fin:
            precedance = 1
        else:
            if borne_periode == self.debut:
                self.debut = borne
                precedance = -1
            elif borne_periode == self.fin:
                self.fin = borne
                precedance = 1
        return precedance
