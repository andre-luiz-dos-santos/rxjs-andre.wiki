```ts
import { BehaviorSubject, from, Observable, ObservableInput } from "rxjs";
import { audit, concatMap, finalize } from "rxjs/operators";

export function auditMap<T, R>(
  project: (sourceValue: T) => ObservableInput<R>
) {
  return function (source: Observable<T>) {
    return new Observable<R>(observer => {
      const timer = new BehaviorSubject(null);

      return source
        .pipe(audit(() => timer), concatMap(run))
        .subscribe(observer);

      function run(value: T) {
        return from(project(value)).pipe(
          finalize(() => { timer.next(null) }));
      }
    });
  };
}
```