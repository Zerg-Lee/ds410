
from mrjob.job import MRJob

class CharacterPosition(MRJob):
    def mapper(self,key,line):
        words = line.split()
        for w in words:
            char_pos_num = -1
            for c in w:
                char_pos_num=char_pos_num+1
                yield ([c,char_pos_num],1)

    def reducer(self,key,values):
        yield (key,sum(values))

if __name__ == '__main__':
    CharacterPosition.run()
