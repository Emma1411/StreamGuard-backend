from api.repositories.profile_table import ProfileTable


class ProfileService:
    def __init__(self, table: ProfileTable):
        self._table = table

    def get(self, account_id: str) -> dict | None:
        return self._table.get(account_id)