"""Types shared by the command definitions of the sarc CLI."""

from collections.abc import Sequence
from typing import Annotated

from cyclopts import Parameter

#: ``--cluster-names a b`` (or ``-c a b``): the clusters a scraper runs on.
ClusterNames = Annotated[
    Sequence[str],
    Parameter(
        name=["--cluster-names", "-c"],
        consume_multiple=True,
        help="Names of the clusters to run on.",
    ),
]

#: ``--since`` of the parse commands: the cache is replayed from that date on.
SinceParsedDate = Annotated[
    str | None,
    Parameter(
        help=(
            "Start parsing the cache from the specified date, otherwise use the "
            "last parsed date from the database. "
            "NB: Naive date will be interpreted as in local timezone."
        )
    ),
]

#: ``--[no-]update-parsed-date`` of the parse commands.
#: ``--noupdate_parsed_date`` is the spelling simple-parsing generated (``--no``
#: glued onto the field name); deployed scripts use it, so it stays accepted.
UpdateParsedDate = Annotated[
    bool,
    Parameter(
        help="Update the last parsed date in the database",
        negative_alias=("--noupdate-parsed-date", "--noupdate_parsed_date"),
    ),
]
