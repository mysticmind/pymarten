"""What all projections have in common."""


class Projection:
    @property
    def name(self) -> str:
        """Must be unique in the store, and the same as in .NET if both run the projection."""
        return type(self).__name__
