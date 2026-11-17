def fibonacci_numbers(count):
    a, b = 0, 1
    for _ in range(count):
        yield a
        a, b = b, a + b


for number in fibonacci_numbers(15):
    print(number)
