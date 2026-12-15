from dataclasses import dataclass

from simple_parsing import subparsers

from .backfill_series import BackfillSeriesCommand
from .refresh_series_day import RefreshSeriesDayCommand


@dataclass
class Db:
    command: BackfillSeriesCommand | RefreshSeriesDayCommand = subparsers(
        {
            "backfill-series": BackfillSeriesCommand,
            "refresh-series-day": RefreshSeriesDayCommand,
        }
    )

    def execute(self) -> int:
        return self.command.execute()
