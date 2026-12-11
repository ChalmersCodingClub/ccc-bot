import sqlite3


class UserDbConn:
    """Discord account -> Kattis identity (/setname).

    `realname` is the display name the user gave; `shortname` is the Kattis
    slug it resolved to, which is what the bot reads by (it survives a rename
    and tells two accounts with one name apart). `shortname` is NULL while the
    name is not, or not uniquely, a known account; the bot then looks the name
    up on every use, so it starts working once the account is scraped."""

    def __init__(self, db_file):
        self.conn = sqlite3.connect(db_file)
        self.create_realname_table()

    def create_realname_table(self):
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS realname ('
            'discord_id   TEXT PRIMARY KEY,'
            'realname     TEXT,'
            'shortname    TEXT'
            ')'
        )
        # Migration for DBs that predate the shortname column (2026-12).
        cols = [r[1] for r in self.conn.execute('PRAGMA table_info(realname)')]
        if 'shortname' not in cols:
            self.conn.execute('ALTER TABLE realname ADD COLUMN shortname TEXT')
            self.conn.commit()

    def remove_realname(self, discord_id):
        self.conn.execute("DELETE FROM realname WHERE discord_id=?", (discord_id,))
        self.conn.commit()

    def set_realname(self, discord_id, username, shortname=None):
        self.conn.execute(
            "INSERT OR REPLACE INTO realname (discord_id, realname, shortname) VALUES (?,?,?)",
            (discord_id, username, shortname))
        self.conn.commit()

    def get_realname(self, discord_id):
        s = self.conn.execute("SELECT realname from realname WHERE discord_id=?", (discord_id,)).fetchall()
        if(len(s) == 0): return None
        return s[0][0]

    def get_identity(self, discord_id):
        """(realname, shortname) or None; shortname may be None."""
        return self.conn.execute(
            "SELECT realname, shortname FROM realname WHERE discord_id=?", (discord_id,)).fetchone()
