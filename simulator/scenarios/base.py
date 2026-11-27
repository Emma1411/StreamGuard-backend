from dataclasses import dataclass


@dataclass
class Labeled:
    tx: dict
    is_trigger: bool  # transaction sur laquelle l'alerte est attendue


@dataclass
class ScenarioInstance:
    scenario_id: str
    rule: str
    items: list[Labeled]