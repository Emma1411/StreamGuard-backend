from detector.models.account_state import AccountState

STATE_KEY = "acct"


def load_state(state) -> AccountState:
    raw = state.get(STATE_KEY)
    return AccountState.from_dict(raw) if raw else AccountState()


def save_state(state, acct: AccountState) -> None:
    state.set(STATE_KEY, acct.to_dict())