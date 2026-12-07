# Accounting

Platform accounting for EODH: what each workspace has consumed, what it was charged in credits,
and whether it has spent more credit than the platform extends to it.

## Credit

**Balance**:
The sum of every credit movement a workspace has had: grants in, charges out, corrections either
way. It may be negative.
_Avoid_: Funds, wallet

**Allowance**:
How far below zero the platform lets a workspace's balance go, in credits. Never negative; zero
means none, and a workspace with a zero allowance goes straight from in credit to overdrawn. An
allowance override may instead be unlimited, and a workspace with an unlimited allowance is never
overdrawn. The default allowance may not be unlimited.
_Avoid_: Limit, overdraft limit, credit limit, budget

**Default allowance**:
The allowance of every workspace that has no override. Changing it changes those workspaces'
allowance at once.
_Avoid_: Platform limit, budget policy

**Allowance override**:
An allowance set for one workspace, replacing the default allowance for it.
_Avoid_: Workspace budget, custom limit

**Credit status**:
Where a workspace's balance stands against zero and its allowance: in credit, in allowance or
overdrawn. A workspace has exactly one credit status at a time.
_Avoid_: Budget status, account state

**In credit**:
A workspace whose balance is zero or more.
_Avoid_: Recovered, solvent, not overdrawn (a workspace in allowance is not overdrawn either)

**In allowance**:
A workspace whose balance is below zero but not past its allowance: at or above the negative of
its allowance. With an unlimited allowance, every negative balance is in allowance. Its users
should top up before it becomes overdrawn.
_Avoid_: Low balance, warning, near limit

**Overdrawn**:
A workspace whose balance is below the negative of its allowance. Sitting exactly at that line is
in allowance, not overdrawn.
_Avoid_: Over budget, in breach, negative (a negative balance within the allowance is in
allowance)

**Credit status transition**:
A workspace moving from one credit status to another. Every transition is announced, with the
status it left and the status it entered.
_Avoid_: Breach, alert, notification

**Suspended**:
Reserved for a future feature (#247 in eodhp-sparkgeo-pm): a workspace that the platform stops
from starting new work because it is overdrawn. Overdrawn is the accounting fact; suspended is
what the platform enforces about it.
_Avoid_: Using it to mean overdrawn

**Budget**:
Reserved for a future feature: a spending target a workspace owner sets for themselves. Separate
from the allowance, which the platform sets.
_Avoid_: Using it to mean the allowance
