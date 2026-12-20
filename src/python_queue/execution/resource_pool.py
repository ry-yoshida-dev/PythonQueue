from collections.abc import Mapping
from types import MappingProxyType


class ResourcePool:
    """
    Named resources with a limited number of units, such as connections or devices, held by running jobs.

    Not thread-safe: the queue uses it under its lock.
    """

    def __init__(self, capacities: Mapping[str, int]) -> None:
        """
        Make every unit available.

        Parameters
        ----------
        capacities : Mapping[str, int]
            Units of each resource.

        Raises
        ------
        ValueError
            If a capacity is below 1.
        """
        for name, units in capacities.items():
            if units < 1:
                raise ValueError(f"The resource {name!r} needs a capacity of at least 1, got {units}.")
        self._capacities: Mapping[str, int] = MappingProxyType(dict(capacities))
        self._available: dict[str, int] = dict(capacities)

    @property
    def capacities(self) -> Mapping[str, int]:
        """
        Units of each resource.

        Returns
        -------
        Mapping[str, int]
            Capacity by resource name.
        """
        return self._capacities

    @property
    def available(self) -> Mapping[str, int]:
        """
        Units of each resource nobody holds.

        Returns
        -------
        Mapping[str, int]
            Live, read-only view of the free units by resource name.
        """
        return MappingProxyType(self._available)

    def validate(self, required: Mapping[str, int]) -> None:
        """
        Check that some units could ever be held at once.

        Parameters
        ----------
        required : Mapping[str, int]
            Units by resource name.

        Raises
        ------
        ValueError
            If a resource is unknown or ``required`` exceeds its capacity.
        """
        for name, units in required.items():
            capacity: int | None = self._capacities.get(name)
            if capacity is None:
                raise ValueError(f"Unknown resource {name!r}; the queue has {sorted(self._capacities)}.")
            if units > capacity:
                raise ValueError(f"{units} units of {name!r} exceed its capacity of {capacity}.")

    def shortage(self, required: Mapping[str, int]) -> frozenset[str]:
        """
        Resources lacking units to hold some.

        Parameters
        ----------
        required : Mapping[str, int]
            Units by resource name.

        Returns
        -------
        frozenset[str]
            Names of the resources with too few units; empty if ``required`` can be held.
        """
        return frozenset(name for name, units in required.items() if self._available[name] < units)

    def acquire(self, required: Mapping[str, int]) -> None:
        """
        Hold units.

        Parameters
        ----------
        required : Mapping[str, int]
            Units by resource name.

        Raises
        ------
        ValueError
            If some resource lacks units.
        """
        lacking: frozenset[str] = self.shortage(required)
        if lacking:
            raise ValueError(f"Too few units available of {sorted(lacking)}.")
        for name, units in required.items():
            self._available[name] -= units

    def release(self, required: Mapping[str, int]) -> None:
        """
        Give back held units.

        Parameters
        ----------
        required : Mapping[str, int]
            Units by resource name, as acquired.
        """
        for name, units in required.items():
            self._available[name] += units
