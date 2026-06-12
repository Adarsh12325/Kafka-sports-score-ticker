import random
import uuid
from datetime import datetime

MATCHES_CONFIG = {
    "match_1": {"sport": "Football", "teams": ["Real Madrid", "Barcelona"]},
    "match_2": {"sport": "Football", "teams": ["Manchester City", "Liverpool"]},
    "match_3": {"sport": "Football", "teams": ["Bayern Munich", "Borussia Dortmund"]},
    "match_4": {"sport": "Football", "teams": ["Paris Saint-Germain", "Marseille"]},
    "match_5": {"sport": "Football", "teams": ["Juventus", "AC Milan"]}
}

EVENT_TYPES = ["FOUL", "SHOT", "CORNER", "OFFSIDE", "YELLOW_CARD", "GOAL"]
PLAYERS = {
    "Real Madrid": ["Vinicius Jr.", "Bellingham", "Mbappe", "Rodrygo", "Valverde"],
    "Barcelona": ["Lewandowski", "Lamine Yamal", "Raphinha", "Pedri", "Gavi"],
    "Manchester City": ["Haaland", "De Bruyne", "Foden", "Bernardo", "Rodri"],
    "Liverpool": ["Salah", "Luis Diaz", "Nunez", "Szoboszlai", "Mac Allister"],
    "Bayern Munich": ["Harry Kane", "Musiala", "Sane", "Gnabry", "Kimmich"],
    "Borussia Dortmund": ["Brandt", "Adeyemi", "Sabitzer", "Malen", "Can"],
    "Paris Saint-Germain": ["Dembele", "Barcola", "Vitinha", "Hakimi", "Zaire-Emery"],
    "Marseille": ["Greenwood", "Wahi", "Harit", "Hojbjerg", "Kondogbia"],
    "Juventus": ["Vlahovic", "Yildiz", "Weah", "Koopmeiners", "Locatelli"],
    "AC Milan": ["Rafael Leao", "Pulisic", "Morata", "Reijnders", "Loftus-Cheek"]
}

class MatchSimulator:
    def __init__(self, match_id: str, sport: str, teams: list):
        self.match_id = match_id
        self.sport = sport
        self.teams = teams
        self.score = [0, 0]
        self.minute = 0
        self.status = "SCHEDULED"  # SCHEDULED, LIVE, HALFTIME, FULLTIME
        self.is_finished = False

    def generate_event(self):
        """
        Simulates one tick of the match. Returns a dictionary event, or None.
        Also returns a boolean flag indicating if it is a high-priority alert.
        """
        if self.is_finished:
            return None, False

        timestamp_str = datetime.utcnow().isoformat() + "Z"
        event_id = str(uuid.uuid4())

        # Match state changes
        if self.status == "SCHEDULED":
            self.status = "LIVE"
            self.minute = 1
            event = {
                "eventId": event_id,
                "matchId": self.match_id,
                "sport": self.sport,
                "timestamp": timestamp_str,
                "eventType": "KICKOFF",
                "data": {
                    "teams": self.teams,
                    "message": f"Match started: {self.teams[0]} vs {self.teams[1]}!"
                }
            }
            return event, True

        # Advance match minutes
        self.minute += random.randint(1, 3)

        if self.minute >= 45 and self.status == "LIVE" and self.minute < 48:
            self.status = "HALFTIME"
            event = {
                "eventId": event_id,
                "matchId": self.match_id,
                "sport": self.sport,
                "timestamp": timestamp_str,
                "eventType": "HALFTIME",
                "data": {
                    "score": self.score.copy(),
                    "message": f"Halftime: {self.teams[0]} {self.score[0]} - {self.score[1]} {self.teams[1]}"
                }
            }
            return event, True

        if self.status == "HALFTIME":
            self.status = "LIVE"
            self.minute = 46
            event = {
                "eventId": event_id,
                "matchId": self.match_id,
                "sport": self.sport,
                "timestamp": timestamp_str,
                "eventType": "SECOND_HALF",
                "data": {
                    "message": f"Second half kicked off for {self.teams[0]} vs {self.teams[1]}"
                }
            }
            return event, True

        if self.minute >= 90:
            self.status = "FULLTIME"
            self.is_finished = True
            event = {
                "eventId": event_id,
                "matchId": self.match_id,
                "sport": self.sport,
                "timestamp": timestamp_str,
                "eventType": "FULLTIME",
                "data": {
                    "score": self.score.copy(),
                    "message": f"Fulltime: {self.teams[0]} {self.score[0]} - {self.score[1]} {self.teams[1]}"
                }
            }
            return event, True

        # Regular event simulation
        event_type = random.choice(EVENT_TYPES)
        acting_team_idx = random.randint(0, 1)
        acting_team = self.teams[acting_team_idx]
        other_team = self.teams[1 - acting_team_idx]
        player = random.choice(PLAYERS[acting_team])

        is_alert = False
        data = {
            "team": acting_team,
            "minute": self.minute,
            "player": player
        }

        if event_type == "GOAL":
            self.score[acting_team_idx] += 1
            is_alert = True
            data["score"] = self.score.copy()
            data["message"] = f"GOAL! {player} scores for {acting_team}! {self.teams[0]} {self.score[0]} - {self.score[1]} {self.teams[1]}"
        elif event_type == "YELLOW_CARD":
            data["message"] = f"Yellow Card shown to {player} ({acting_team})"
        elif event_type == "RED_CARD":
            is_alert = True
            data["message"] = f"RED CARD! {player} ({acting_team}) is sent off!"
        elif event_type == "SHOT":
            outcome = random.choice(["saved by goalkeeper", "missed wide", "blocked by defender"])
            data["message"] = f"Shot by {player} ({acting_team}) - {outcome}."
        elif event_type == "FOUL":
            data["message"] = f"Foul committed by {player} ({acting_team})."
        else:
            data["message"] = f"{event_type.capitalize()} for {acting_team}."

        event = {
            "eventId": event_id,
            "matchId": self.match_id,
            "sport": self.sport,
            "timestamp": timestamp_str,
            "eventType": event_type,
            "data": data
        }

        return event, is_alert
