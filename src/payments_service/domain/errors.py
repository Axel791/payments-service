class InvalidDecision(ValueError):
    """Only a pending payment may receive a final gateway decision."""
