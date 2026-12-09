//! Places Exchanges by cost: the planner, not hand-written code, decides how data moves.
//!
//! The local search picks the operators and join order. This pass then keeps, for every
//! node, the cheapest implementation for each distribution it can deliver (`Any` for
//! partitioned scans, `Hash(keys)`, `Singleton`). A parent states the distribution it
//! requires of each input, and when an input delivers another one an Exchange *enforcer*
//! is added and its network cost charged. Nothing is added when the trait already holds.
//!
//! - A scan delivers `Any`; filters and projections keep their input's distribution.
//! - A hash join needs both inputs `Hash` on its keys, or one input broadcast to every
//!   worker; the alternative of gathering both on one worker is also costed.
//! - An aggregate runs on gathered rows, on rows already hashed by (some of) its group
//!   columns, after a shuffle by its group columns, or as partial then final (AVG as a
//!   partial SUM and COUNT, divided after the final step).
//! - Sort, TopN and Limit need `Singleton`; so does the root. A TopN or Limit over spread
//!   rows may first keep each worker's own best rows, so only those are gathered.
//! - A required collation is enforced with a Sort unless the plan already has it.
//!
//! Work on partitioned data is divided by the number of workers; work on gathered or
//! broadcast data is not. Moving a value over the network costs [`NETWORK_PER_VALUE`]
//! (broadcast: once per worker). Every plan produced here is valid for the coordinator's
//! stage cutting except for combinations it rejects (such as two different key types
//! hashed together), which the coordinator checks before running.

use common::{
    AggregateCall, AggregateFunction, AggregateMode, BinaryOp, Collation, CommonError, Convention,
    DataType, Distribution, Expr, PhysicalPlan, Result, TraitSet,
};

use super::{BestPlan, plan_with_traits};
use crate::cost::{Cost, Estimate, estimate};

/// Estimated cost of sending one value to one worker.
const NETWORK_PER_VALUE: f64 = 0.5;

/// Plans `logical` for `workers` workers; the result is gathered on one node.
pub fn plan_distributed(
    logical: &common::LogicalPlan,
    rows: &impl Fn(&str) -> Result<u64>,
    workers: usize,
) -> Result<BestPlan> {
    let required = TraitSet {
        convention: Convention::Worker,
        distribution: Distribution::Singleton,
        collation: Collation::none(),
    };
    plan_distributed_with_traits(logical, rows, workers, &required)
}

/// Plans `logical` so that its output has the required distribution and collation.
///
/// Supports the Worker convention. A collation needs the rows on one node.
pub fn plan_distributed_with_traits(
    logical: &common::LogicalPlan,
    rows: &impl Fn(&str) -> Result<u64>,
    workers: usize,
    required: &TraitSet,
) -> Result<BestPlan> {
    if workers == 0 {
        return Err(invalid("a distributed plan needs at least one worker"));
    }
    if required.convention != Convention::Worker {
        return Err(invalid(format!(
            "distributed planner does not support required traits {required}"
        )));
    }
    if !required.collation.is_none() && required.distribution != Distribution::Singleton {
        return Err(invalid("a collation requires a singleton distribution"));
    }
    let local = plan_with_traits(
        logical,
        rows,
        &TraitSet {
            convention: Convention::Worker,
            distribution: Distribution::Any,
            collation: Collation::none(),
        },
    )?;
    let planner = Planner {
        rows,
        workers: workers as f64,
    };
    let candidates = planner.candidates(&local.plan)?;
    let mut chosen = if required.distribution == Distribution::Any {
        cheapest(candidates)
    } else {
        planner.cheapest_enforced(&candidates, &required.distribution)?
    };
    if !required.collation.is_none() && !has_collation(&chosen.plan, &required.collation) {
        let n = chosen.rows;
        chosen = Candidate {
            plan: PhysicalPlan::Sort {
                input: Box::new(chosen.plan),
                keys: required.collation.0.clone(),
            },
            cost: chosen.cost + cpu(n * n.max(2.0).log2()),
            ..chosen
        };
    }
    chosen.plan.schema()?;
    Ok(BestPlan {
        plan: chosen.plan,
        estimate: Estimate {
            rows: chosen.rows,
            distinct: chosen.rows,
            cost: chosen.cost,
        },
    })
}

fn has_collation(plan: &PhysicalPlan, collation: &Collation) -> bool {
    match plan {
        PhysicalPlan::Sort { keys, .. } | PhysicalPlan::TopN { keys, .. } => {
            keys.starts_with(&collation.0)
        }
        _ => false,
    }
}

fn invalid(message: impl Into<String>) -> CommonError {
    CommonError::InvalidPlan(message.into())
}

/// An implementation of a node, with the distribution of its output.
#[derive(Debug, Clone)]
struct Candidate {
    plan: PhysicalPlan,
    distribution: Distribution,
    rows: f64,
    cost: Cost,
}

fn cpu(amount: f64) -> Cost {
    Cost {
        cpu: amount,
        io: 0.0,
        network: 0.0,
    }
}

fn network(amount: f64) -> Cost {
    Cost {
        cpu: 0.0,
        io: 0.0,
        network: amount,
    }
}

fn scale(cost: Cost, factor: f64) -> Cost {
    Cost {
        cpu: cost.cpu * factor,
        io: cost.io * factor,
        network: cost.network * factor,
    }
}

fn cheapest(candidates: Vec<Candidate>) -> Candidate {
    candidates
        .into_iter()
        .reduce(|best, next| {
            if next.cost.total() < best.cost.total() {
                next
            } else {
                best
            }
        })
        .expect("at least one candidate")
}

/// Keeps the cheapest candidate for each distribution; the first one wins ties.
fn keep(candidates: &mut Vec<Candidate>, new: Candidate) {
    match candidates
        .iter_mut()
        .find(|c| c.distribution == new.distribution)
    {
        Some(old) if new.cost.total() < old.cost.total() => *old = new,
        Some(_) => {}
        None => candidates.push(new),
    }
}

fn partitioned(distribution: &Distribution) -> bool {
    matches!(distribution, Distribution::Any | Distribution::Hash(_))
}

struct Planner<'a, F> {
    rows: &'a F,
    workers: f64,
}

impl<F: Fn(&str) -> Result<u64>> Planner<'_, F> {
    /// The work of one node itself, as the local model estimates it.
    fn own(&self, node: &PhysicalPlan) -> Result<(Estimate, Cost)> {
        let total = estimate(node, self.rows)?;
        let mut own = total.cost;
        for input in node.inputs() {
            let below = estimate(input, self.rows)?.cost;
            own = Cost {
                cpu: (own.cpu - below.cpu).max(0.0),
                io: (own.io - below.io).max(0.0),
                network: (own.network - below.network).max(0.0),
            };
        }
        Ok((total, own))
    }

    /// Work divided over the workers when the data is partitioned.
    fn spread(&self, cost: Cost, distribution: &Distribution) -> Cost {
        if partitioned(distribution) {
            scale(cost, 1.0 / self.workers)
        } else {
            cost
        }
    }

    /// `candidate` with the required distribution, adding an Exchange if it lacks it.
    fn enforce(&self, candidate: &Candidate, required: &Distribution) -> Result<Candidate> {
        if candidate.distribution == *required {
            return Ok(candidate.clone());
        }
        if matches!(required, Distribution::Any) {
            return Ok(candidate.clone());
        }
        let width = candidate.plan.schema()?.len().max(1) as f64;
        let copies = if *required == Distribution::Broadcast {
            self.workers
        } else {
            1.0
        };
        Ok(Candidate {
            plan: PhysicalPlan::Exchange {
                input: Box::new(candidate.plan.clone()),
                distribution: required.clone(),
            },
            distribution: required.clone(),
            rows: candidate.rows,
            cost: candidate.cost + network(candidate.rows * width * NETWORK_PER_VALUE * copies),
        })
    }

    fn cheapest_enforced(
        &self,
        candidates: &[Candidate],
        required: &Distribution,
    ) -> Result<Candidate> {
        let enforced = candidates
            .iter()
            .map(|c| self.enforce(c, required))
            .collect::<Result<Vec<_>>>()?;
        Ok(cheapest(enforced))
    }

    fn candidates(&self, node: &PhysicalPlan) -> Result<Vec<Candidate>> {
        let (total, own) = self.own(node)?;
        let mut found = Vec::new();
        match node {
            PhysicalPlan::Scan { .. } => found.push(Candidate {
                plan: node.clone(),
                distribution: Distribution::Any,
                rows: total.rows,
                cost: self.spread(own, &Distribution::Any),
            }),
            PhysicalPlan::Filter { input, predicate } => {
                for c in self.candidates(input)? {
                    keep(
                        &mut found,
                        Candidate {
                            plan: PhysicalPlan::Filter {
                                input: Box::new(c.plan),
                                predicate: predicate.clone(),
                            },
                            rows: total.rows,
                            cost: c.cost + self.spread(own, &c.distribution),
                            distribution: c.distribution,
                        },
                    );
                }
            }
            PhysicalPlan::Project {
                input,
                exprs,
                names,
            } => {
                let below = self.candidates(input)?;
                let project = |input: PhysicalPlan| PhysicalPlan::Project {
                    input: Box::new(input),
                    exprs: exprs.clone(),
                    names: names.clone(),
                };
                for c in &below {
                    // Hash keys must survive the projection to stay usable above it.
                    let distribution = match &c.distribution {
                        Distribution::Hash(keys) => {
                            let moved: Option<Vec<usize>> = keys
                                .iter()
                                .map(|k| exprs.iter().position(|e| *e == Expr::InputRef(*k)))
                                .collect();
                            match moved {
                                Some(keys) => Distribution::Hash(keys),
                                None => continue,
                            }
                        }
                        other => other.clone(),
                    };
                    keep(
                        &mut found,
                        Candidate {
                            plan: project(c.plan.clone()),
                            rows: total.rows,
                            cost: c.cost + self.spread(own, &c.distribution),
                            distribution,
                        },
                    );
                }
                if found.is_empty() {
                    let c = self.cheapest_enforced(&below, &Distribution::Singleton)?;
                    found.push(Candidate {
                        plan: project(c.plan),
                        distribution: Distribution::Singleton,
                        rows: total.rows,
                        cost: c.cost + own,
                    });
                }
            }
            PhysicalPlan::Sort { input, keys } => {
                let c =
                    self.cheapest_enforced(&self.candidates(input)?, &Distribution::Singleton)?;
                found.push(Candidate {
                    plan: PhysicalPlan::Sort {
                        input: Box::new(c.plan),
                        keys: keys.clone(),
                    },
                    distribution: Distribution::Singleton,
                    rows: total.rows,
                    cost: c.cost + own,
                });
            }
            PhysicalPlan::TopN { input, keys, fetch } => {
                let top = |input| PhysicalPlan::TopN {
                    input: Box::new(input),
                    keys: keys.clone(),
                    fetch: *fetch,
                };
                self.bounded(input, *fetch, total.rows, own, &mut found, top)?;
            }
            PhysicalPlan::Limit { input, fetch } => {
                let limit = |input| PhysicalPlan::Limit {
                    input: Box::new(input),
                    fetch: *fetch,
                };
                self.bounded(input, *fetch, total.rows, own, &mut found, limit)?;
            }
            PhysicalPlan::HashJoin { .. } => self.join(node, total.rows, own, &mut found)?,
            PhysicalPlan::HashAggregate { .. } => {
                self.aggregate(node, total.rows, own, &mut found)?
            }
            PhysicalPlan::Exchange { .. } | PhysicalPlan::StageInput { .. } => {
                return Err(invalid("the local plan must not contain Exchanges"));
            }
        }
        Ok(found)
    }

    /// A TopN or Limit, built by `make` over an input. It needs all rows in one place, so
    /// either everything is gathered first, or, when the input is spread over the workers,
    /// each worker first keeps its own best `fetch` rows, and only those are gathered and cut
    /// again. Both give the same rows: a row in the overall first `fetch` is also in its own
    /// worker's first `fetch`. The cheaper plan wins; the second one sends far fewer rows.
    fn bounded(
        &self,
        input: &PhysicalPlan,
        fetch: usize,
        out_rows: f64,
        own: Cost,
        found: &mut Vec<Candidate>,
        make: impl Fn(PhysicalPlan) -> PhysicalPlan,
    ) -> Result<()> {
        let below = self.candidates(input)?;
        let gathered = self.cheapest_enforced(&below, &Distribution::Singleton)?;
        keep(
            found,
            Candidate {
                plan: make(gathered.plan),
                distribution: Distribution::Singleton,
                rows: out_rows,
                cost: gathered.cost + own,
            },
        );
        for c in below.iter().filter(|c| partitioned(&c.distribution)) {
            let kept = c.rows.min(fetch as f64 * self.workers);
            let local = Candidate {
                plan: make(c.plan.clone()),
                distribution: c.distribution.clone(),
                rows: kept,
                cost: c.cost + self.spread(own, &c.distribution),
            };
            let gathered = self.enforce(&local, &Distribution::Singleton)?;
            keep(
                found,
                Candidate {
                    plan: make(gathered.plan),
                    distribution: Distribution::Singleton,
                    rows: out_rows,
                    cost: gathered.cost + scale(own, kept / c.rows.max(1.0)),
                },
            );
        }
        Ok(())
    }

    fn join(
        &self,
        node: &PhysicalPlan,
        out_rows: f64,
        own: Cost,
        found: &mut Vec<Candidate>,
    ) -> Result<()> {
        let PhysicalPlan::HashJoin {
            left,
            right,
            left_keys,
            right_keys,
            filter,
        } = node
        else {
            unreachable!("a join");
        };
        let lc = self.candidates(left)?;
        let rc = self.candidates(right)?;
        let (left_schema, right_schema) = (left.schema()?, right.schema()?);
        let join = |l: PhysicalPlan, r: PhysicalPlan| PhysicalPlan::HashJoin {
            left: Box::new(l),
            right: Box::new(r),
            left_keys: left_keys.clone(),
            right_keys: right_keys.clone(),
            filter: filter.clone(),
        };
        // The cost of the node splits into scanning the probe side, building the hash
        // table (twice the build rows, as in the local model) and matching.
        let probe = lc[0].rows;
        let build = 2.0 * rc[0].rows;
        let matching = (own.total() - probe - build).max(0.0);
        let p = self.workers;

        let comparable = !left_keys.is_empty()
            && left_keys.len() == right_keys.len()
            && left_keys.iter().zip(right_keys).all(|(&l, &r)| {
                left_schema.fields()[l].data_type == right_schema.fields()[r].data_type
            });
        if comparable {
            let l = self.cheapest_enforced(&lc, &Distribution::Hash(left_keys.clone()))?;
            let r = self.cheapest_enforced(&rc, &Distribution::Hash(right_keys.clone()))?;
            keep(
                found,
                Candidate {
                    plan: join(l.plan, r.plan),
                    distribution: Distribution::Hash(left_keys.clone()),
                    rows: out_rows,
                    cost: l.cost + r.cost + scale(own, 1.0 / p),
                },
            );
        }

        let broadcast_right = self.cheapest_enforced(&rc, &Distribution::Broadcast)?;
        for l in lc.iter().filter(|c| partitioned(&c.distribution)) {
            keep(
                found,
                Candidate {
                    plan: join(l.plan.clone(), broadcast_right.plan.clone()),
                    distribution: l.distribution.clone(),
                    rows: out_rows,
                    cost: l.cost + broadcast_right.cost + cpu((probe + matching) / p + build),
                },
            );
        }

        let broadcast_left = self.cheapest_enforced(&lc, &Distribution::Broadcast)?;
        let offset = left_schema.len();
        for r in rc.iter().filter(|c| partitioned(&c.distribution)) {
            let distribution = match &r.distribution {
                Distribution::Hash(keys) => {
                    Distribution::Hash(keys.iter().map(|k| k + offset).collect())
                }
                other => other.clone(),
            };
            keep(
                found,
                Candidate {
                    plan: join(broadcast_left.plan.clone(), r.plan.clone()),
                    distribution,
                    rows: out_rows,
                    cost: broadcast_left.cost + r.cost + cpu(probe + (build + matching) / p),
                },
            );
        }

        let l = self.cheapest_enforced(&lc, &Distribution::Singleton)?;
        let r = self.cheapest_enforced(&rc, &Distribution::Singleton)?;
        keep(
            found,
            Candidate {
                plan: join(l.plan, r.plan),
                distribution: Distribution::Singleton,
                rows: out_rows,
                cost: l.cost + r.cost + own,
            },
        );
        Ok(())
    }

    fn aggregate(
        &self,
        node: &PhysicalPlan,
        out_rows: f64,
        own: Cost,
        found: &mut Vec<Candidate>,
    ) -> Result<()> {
        let PhysicalPlan::HashAggregate {
            input,
            group_by,
            aggs,
            mode,
        } = node
        else {
            unreachable!("an aggregate");
        };
        if *mode != AggregateMode::Single {
            return Err(invalid("the local plan must not contain split aggregates"));
        }
        let cands = self.candidates(input)?;
        let groups = group_by.len();
        let aggregate = |input: PhysicalPlan, mode| PhysicalPlan::HashAggregate {
            input: Box::new(input),
            group_by: group_by.clone(),
            aggs: aggs.clone(),
            mode,
        };
        let grouped = |distribution: &Distribution| match distribution {
            Distribution::Hash(keys) if !keys.is_empty() => keys
                .iter()
                .map(|k| group_by.iter().position(|g| g == k))
                .collect::<Option<Vec<usize>>>(),
            _ => None,
        };

        let gathered = self.cheapest_enforced(&cands, &Distribution::Singleton)?;
        keep(
            found,
            Candidate {
                plan: aggregate(gathered.plan, AggregateMode::Single),
                distribution: Distribution::Singleton,
                rows: out_rows,
                cost: gathered.cost + own,
            },
        );
        if groups == 0 {
            return self.split_aggregate(&cands, group_by, aggs, out_rows, own, found);
        }

        for c in &cands {
            if let Some(keys) = grouped(&c.distribution) {
                keep(
                    found,
                    Candidate {
                        plan: aggregate(c.plan.clone(), AggregateMode::Single),
                        distribution: Distribution::Hash(keys),
                        rows: out_rows,
                        cost: c.cost + scale(own, 1.0 / self.workers),
                    },
                );
            }
        }
        let shuffled = self.cheapest_enforced(&cands, &Distribution::Hash(group_by.clone()))?;
        keep(
            found,
            Candidate {
                plan: aggregate(shuffled.plan, AggregateMode::Single),
                distribution: Distribution::Hash((0..groups).collect()),
                rows: out_rows,
                cost: shuffled.cost + scale(own, 1.0 / self.workers),
            },
        );
        self.split_aggregate(&cands, group_by, aggs, out_rows, own, found)
    }

    /// Partial aggregates next to the data, then a final aggregate after an Exchange.
    fn split_aggregate(
        &self,
        cands: &[Candidate],
        group_by: &[usize],
        aggs: &[AggregateCall],
        out_rows: f64,
        own: Cost,
        found: &mut Vec<Candidate>,
    ) -> Result<()> {
        let groups = group_by.len();
        // AVG cannot be merged from partial averages, so it runs as a partial SUM and COUNT,
        // which are merged, and a Project divides them at the end.
        let mut partial_aggs = Vec::new();
        let mut columns = Vec::new();
        for call in aggs {
            let at = groups + partial_aggs.len();
            if call.func == AggregateFunction::Avg {
                let part = |func, suffix| {
                    AggregateCall::new(func, call.arg, format!("{}${suffix}", call.name))
                };
                partial_aggs.push(part(AggregateFunction::Sum, "sum"));
                partial_aggs.push(part(AggregateFunction::Count, "count"));
                let float = |column| Expr::cast(Expr::col(column), DataType::Float64);
                columns.push(Expr::binary(BinaryOp::Divide, float(at), float(at + 1)));
            } else {
                partial_aggs.push(call.clone());
                columns.push(Expr::col(at));
            }
        }
        let averages = partial_aggs.len() != aggs.len();
        let final_aggs: Vec<AggregateCall> = partial_aggs
            .iter()
            .enumerate()
            .map(|(i, call)| AggregateCall::new(call.func, Some(groups + i), call.name.clone()))
            .collect();
        for c in cands {
            // Partial aggregates are correct for any partitioning of their input.
            if !matches!(c.distribution, Distribution::Any | Distribution::Hash(_)) {
                continue;
            }
            let partial_rows = c.rows.min(out_rows * self.workers).max(1.0);
            let partial = Candidate {
                plan: PhysicalPlan::HashAggregate {
                    input: Box::new(c.plan.clone()),
                    group_by: group_by.to_vec(),
                    aggs: partial_aggs.clone(),
                    mode: AggregateMode::Partial,
                },
                distribution: Distribution::Any,
                rows: partial_rows,
                cost: c.cost + scale(own, 1.0 / self.workers),
            };
            let mut finals = vec![Distribution::Singleton];
            if groups > 0 {
                finals.push(Distribution::Hash((0..groups).collect()));
            }
            for distribution in finals {
                let moved = self.enforce(&partial, &distribution)?;
                let merge = cpu(partial_rows);
                let mut plan = PhysicalPlan::HashAggregate {
                    input: Box::new(moved.plan),
                    group_by: (0..groups).collect(),
                    aggs: final_aggs.clone(),
                    mode: AggregateMode::Final,
                };
                if averages {
                    // The group columns stay first, so a hash distribution on them holds.
                    let schema = plan.schema()?;
                    let names = schema.fields()[..groups]
                        .iter()
                        .map(|field| field.name.clone())
                        .chain(aggs.iter().map(|call| call.name.clone()))
                        .collect();
                    let exprs = (0..groups).map(Expr::col).chain(columns.clone()).collect();
                    plan = PhysicalPlan::Project {
                        input: Box::new(plan),
                        exprs,
                        names,
                    };
                }
                keep(
                    found,
                    Candidate {
                        plan,
                        cost: moved.cost + self.spread(merge, &distribution),
                        distribution,
                        rows: out_rows,
                    },
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use common::{BinaryOp, DataType, Field, LogicalPlan, Schema, SortKey};

    use super::*;

    fn scan(name: &str) -> LogicalPlan {
        LogicalPlan::scan(
            name,
            Schema::new(vec![
                Field::qualified(name, "id", DataType::Int64),
                Field::qualified(name, "v", DataType::Int64),
            ]),
        )
    }

    fn eq(left: usize, right: usize) -> Expr {
        Expr::binary(BinaryOp::Eq, Expr::col(left), Expr::col(right))
    }

    fn sizes<'a>(
        small: &'a str,
        small_rows: u64,
        big_rows: u64,
    ) -> impl Fn(&str) -> Result<u64> + 'a {
        move |name| Ok(if name == small { small_rows } else { big_rows })
    }

    fn exchanges(plan: &PhysicalPlan) -> Vec<Distribution> {
        let mut found = Vec::new();
        fn walk(plan: &PhysicalPlan, found: &mut Vec<Distribution>) {
            if let PhysicalPlan::Exchange { distribution, .. } = plan {
                found.push(distribution.clone());
            }
            for input in plan.inputs() {
                walk(input, found);
            }
        }
        walk(plan, &mut found);
        found
    }

    #[test]
    fn a_small_table_is_broadcast_and_two_large_ones_are_shuffled() {
        let count = AggregateCall::new(AggregateFunction::Count, None, "n");
        let logical = scan("a")
            .join(scan("b"), eq(0, 2))
            .aggregate(vec![], vec![count]);
        let small = plan_distributed(&logical, &sizes("b", 10, 1_000_000), 3).unwrap();
        assert!(
            exchanges(&small.plan).contains(&Distribution::Broadcast),
            "{}",
            small.plan
        );
        let large = plan_distributed(&logical, &sizes("none", 0, 1_000_000), 3).unwrap();
        let moves = exchanges(&large.plan);
        assert!(!moves.contains(&Distribution::Broadcast), "{}", large.plan);
        assert_eq!(
            moves
                .iter()
                .filter(|d| matches!(d, Distribution::Hash(_)))
                .count(),
            2,
            "{}",
            large.plan
        );
        assert_eq!(large.plan.schema().unwrap(), logical.schema().unwrap());
    }

    #[test]
    fn a_limit_keeps_each_workers_first_rows_before_gathering() {
        let limited = plan_distributed(&scan("t").limit(10), &|_| Ok(1_000_000), 3).unwrap();
        assert_eq!(
            limited.plan.explain(),
            "Limit(fetch=[10])\n  Exchange(distribution=[singleton])\n    Limit(fetch=[10])\n      \
             Scan(table=[t], columns=[id, v])\n"
        );
        let keys = vec![SortKey::desc(1)];
        let top = plan_distributed(&scan("t").sort(keys).limit(5), &|_| Ok(1_000_000), 3).unwrap();
        let text = top.plan.explain();
        assert_eq!(text.matches("TopN(").count(), 2, "{text}");
        assert!(
            text.find("Exchange").unwrap() > text.find("TopN(").unwrap(),
            "{text}"
        );
    }

    #[test]
    fn aggregates_are_split_when_that_reduces_the_rows_moved() {
        let logical = scan("t").aggregate(
            vec![1],
            vec![AggregateCall::new(AggregateFunction::Sum, Some(0), "s")],
        );
        let best = plan_distributed(&logical, &|_| Ok(1_000_000), 3).unwrap();
        let text = best.plan.explain();
        assert!(
            text.contains("mode=[partial]") && text.contains("mode=[final]"),
            "{text}"
        );
    }

    #[test]
    fn nothing_is_added_when_the_traits_already_hold() {
        // Joining on the key the aggregate groups by keeps the rows partitioned: only
        // the two input shuffles and the final gather are needed.
        let logical = scan("a").join(scan("b"), eq(0, 2)).aggregate(
            vec![0],
            vec![AggregateCall::new(AggregateFunction::Count, None, "n")],
        );
        let best = plan_distributed(&logical, &sizes("none", 0, 1_000_000), 3).unwrap();
        let moves = exchanges(&best.plan);
        assert_eq!(moves.len(), 3, "{}", best.plan);
        assert_eq!(moves.first(), Some(&Distribution::Singleton));

        // Already singleton: no further Exchange or Sort.
        let sorted = scan("t").sort(vec![SortKey::asc(0)]);
        let required = TraitSet {
            convention: Convention::Worker,
            distribution: Distribution::Singleton,
            collation: Collation(vec![SortKey::asc(0)]),
        };
        let best = plan_distributed_with_traits(&sorted, &|_| Ok(1000), 3, &required).unwrap();
        assert_eq!(exchanges(&best.plan), [Distribution::Singleton]);
        assert_eq!(best.plan.explain().matches("Sort").count(), 1);
    }

    #[test]
    fn a_missing_collation_adds_a_sort_and_bad_requirements_are_rejected() {
        let required = TraitSet {
            convention: Convention::Worker,
            distribution: Distribution::Singleton,
            collation: Collation(vec![SortKey::desc(1)]),
        };
        let best = plan_distributed_with_traits(&scan("t"), &|_| Ok(10), 2, &required).unwrap();
        assert!(matches!(best.plan, PhysicalPlan::Sort { .. }));
        let hashed = TraitSet {
            distribution: Distribution::Hash(vec![0]),
            ..required.clone()
        };
        assert!(plan_distributed_with_traits(&scan("t"), &|_| Ok(10), 2, &hashed).is_err());
        assert!(plan_distributed(&scan("t"), &|_| Ok(10), 0).is_err());
    }

    #[test]
    fn collation_prefix_is_reused_but_different_order_is_enforced() {
        let sorted = scan("t").sort(vec![SortKey::asc(0), SortKey::desc(1)]);
        let required = TraitSet {
            convention: Convention::Worker,
            distribution: Distribution::Singleton,
            collation: Collation(vec![SortKey::asc(0)]),
        };
        let best = plan_distributed_with_traits(&sorted, &|_| Ok(1000), 3, &required).unwrap();
        assert_eq!(best.plan.explain().matches("Sort").count(), 1);
        assert_eq!(exchanges(&best.plan), [Distribution::Singleton]);

        let different = TraitSet {
            collation: Collation(vec![SortKey::desc(0)]),
            ..required
        };
        let best = plan_distributed_with_traits(&sorted, &|_| Ok(1000), 3, &different).unwrap();
        assert_eq!(best.plan.explain().matches("Sort").count(), 2);
        assert!(
            matches!(best.plan, PhysicalPlan::Sort { keys, .. } if keys == different.collation.0)
        );
    }
}
