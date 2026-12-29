use anyhow::{anyhow, Result};
use serde_json::Value;
use std::{sync::mpsc, thread, time::{Duration, Instant}};

pub trait Operator: Send + 'static {
    fn apply(&mut self, input: Value) -> Result<Option<Value>>;
}
struct Map<F>(F);
impl<F: FnMut(Value) -> Result<Value> + Send + 'static> Operator for Map<F> {
    fn apply(&mut self, input: Value) -> Result<Option<Value>> { (self.0)(input).map(Some) }
}
struct Filter<F>(F);
impl<F: FnMut(&Value) -> Result<bool> + Send + 'static> Operator for Filter<F> {
    fn apply(&mut self, input: Value) -> Result<Option<Value>> {
        if (self.0)(&input)? { Ok(Some(input)) } else { Ok(None) }
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Metrics { pub received: u64, pub emitted: u64, pub filtered: u64, pub elapsed: Duration }

pub struct Dataflow { capacity: usize, operators: Vec<Box<dyn Operator>> }
impl Dataflow {
    pub fn new(capacity: usize) -> Result<Self> {
        if capacity == 0 { return Err(anyhow!("queue capacity must be greater than zero")); }
        Ok(Self { capacity, operators: Vec::new() })
    }
    pub fn map<F: FnMut(Value) -> Result<Value> + Send + 'static>(mut self, f: F) -> Self {
        self.operators.push(Box::new(Map(f))); self
    }
    pub fn filter<F: FnMut(&Value) -> Result<bool> + Send + 'static>(mut self, f: F) -> Self {
        self.operators.push(Box::new(Filter(f))); self
    }
    pub fn execute<I>(self, input: I) -> Result<(Vec<Value>, Metrics)>
    where
        I: IntoIterator<Item = Value> + Send + 'static,
        I::IntoIter: Send + 'static,
    {
        let started = Instant::now();
        let (input_tx, input_rx) = mpsc::sync_channel::<Value>(self.capacity);
        let (output_tx, output_rx) = mpsc::sync_channel::<Result<Option<Value>, String>>(self.capacity);
        let producer = thread::Builder::new().name("stratum-ingress".into()).spawn(move || {
            let mut sent = 0u64;
            for item in input {
                input_tx.send(item).map_err(|_| format!("worker stopped after {sent} records"))?;
                sent += 1;
            }
            Ok::<u64, String>(sent)
        })?;
        let worker = thread::Builder::new().name("stratum-dataflow".into()).spawn(move || {
            let mut operators = self.operators;
            while let Ok(mut item) = input_rx.recv() {
                let mut keep = true;
                for op in &mut operators {
                    match op.apply(item) {
                        Ok(Some(next)) => item = next,
                        Ok(None) => { keep = false; break; }
                        Err(error) => { let _ = output_tx.send(Err(format!("{error:#}"))); return; }
                    }
                }
                if output_tx.send(Ok(if keep { Some(item) } else { None })).is_err() { return; }
            }
        })?;

        let mut values = Vec::new();
        let mut filtered = 0u64;
        let mut operator_error = None;
        for result in output_rx {
            match result {
                Ok(Some(value)) => values.push(value),
                Ok(None) => filtered += 1,
                Err(error) => operator_error = Some(error),
            }
        }
        worker.join().map_err(|_| anyhow!("dataflow worker panicked"))?;
        let sent = producer.join().map_err(|_| anyhow!("ingress thread panicked"))?
            .map_err(|error| anyhow!("input delivery failed: {error}"))?;
        if let Some(error) = operator_error { return Err(anyhow!("operator failed: {error}")); }
        let emitted = values.len() as u64;
        Ok((values, Metrics { received: sent, emitted, filtered, elapsed: started.elapsed() }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test] fn zero_capacity_is_rejected() { assert!(Dataflow::new(0).is_err()); }
    #[test] fn map_then_filter_preserves_order() {
        let flow = Dataflow::new(2).unwrap()
            .map(|mut v| { let n=v["n"].as_i64().ok_or_else(|| anyhow!("missing n"))?; v["n"]=json!(n*2); Ok(v) })
            .filter(|v| Ok(v["n"].as_i64().unwrap_or_default() >= 4));
        let (out,m)=flow.execute(vec![json!({"n":1}),json!({"n":2}),json!({"n":3})]).unwrap();
        assert_eq!(out,vec![json!({"n":4}),json!({"n":6})]);
        assert_eq!((m.received,m.emitted,m.filtered),(3,2,1));
    }
    #[test] fn operator_errors_propagate() {
        let flow=Dataflow::new(1).unwrap().map(|_| Err(anyhow!("operator failure")));
        assert!(flow.execute(vec![json!(1)]).is_err());
    }
    #[test] fn empty_input_is_valid() {
        let (out,m)=Dataflow::new(1).unwrap().execute(Vec::new()).unwrap();
        assert!(out.is_empty()); assert_eq!(m.received,0);
    }
}